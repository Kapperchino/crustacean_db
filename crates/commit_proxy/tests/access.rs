use bytes::Bytes;
use crustacean_commit_proxy::{
    access::{RawAccess, Refusal, Split},
    change::Change,
    tenants::{TenantEntry, TenantLock, Tenants},
};
use crustacean_core::key::KeyRange;
use fastrand::Rng;

const COUNT: i64 = 1000;
const SYSTEM_KEY: &[u8] = b"\xffsf";

fn add(tenants: &mut Tenants, id: i64) {
    tenants.add(&TenantEntry {
        id,
        name: Bytes::from(id.to_string()),
        lock: TenantLock::Open,
        stored: Bytes::new(),
    });
}

fn even_tenants() -> Tenants {
    let mut tenants = Tenants::default();
    (0..COUNT).for_each(|index| add(&mut tenants, index * 2));
    tenants
}

fn key(id: i64, suffix: &[u8]) -> Vec<u8> {
    [&id.to_be_bytes(), suffix].concat()
}

fn first(tenants: &Tenants, key: &[u8]) -> Option<i64> {
    tenants.starting_at(key).next()
}

fn clear<'a>(begin: &'a [u8], end: &'a [u8]) -> Change<'a> {
    Change::clear(begin, end)
}

fn write(key: &[u8]) -> Change<'_> {
    Change::Set { key, value: b"" }
}

fn split(tenants: &Tenants, begin: &[u8], end: &[u8]) -> Vec<KeyRange> {
    let access = RawAccess::check(tenants, [clear(begin, end)].into_iter());
    let [split]: [Split; 1] = access
        .expect("clears are always allowed")
        .splits
        .try_into()
        .expect("one clear is one split");
    split.clears
}

fn range(begin: &[u8], end: &[u8]) -> KeyRange {
    KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))
        .expect("the keys are ordered")
}

#[test]
fn a_key_leads_to_the_first_tenant_at_or_after_it() {
    let mut rng = Rng::with_seed(1);
    let mut tenants = even_tenants();
    assert_eq!(first(&tenants, b""), Some(0));
    assert_eq!(first(&tenants, b"\xff"), None);
    assert_eq!(
        first(&tenants, b"\xff\x01\x02\x03\x04\x05\x06\x07\x08"),
        None
    );
    assert_eq!(
        first(&tenants, b"\x99\x01\x02\x03\x04\x05\x06\x07\x08"),
        None
    );
    for _ in 0..200 {
        let id = rng.i64(0..COUNT) * 2;
        assert_eq!(first(&tenants, &key(id, b"")), Some(id));
        assert_eq!(first(&tenants, &key(id, b"any")), Some(id));
        let id = rng.i64(1..COUNT) * 2;
        assert_eq!(first(&tenants, &key(id - 1, b"")), Some(id));
        let beyond = rng.i64(COUNT * 2..COUNT * 3);
        assert_eq!(first(&tenants, &key(beyond, b"")), None);
    }
    let distant = rng.i64(1 << 32..i64::MAX);
    add(&mut tenants, distant);
    let shortened = key(distant, b"");
    assert_eq!(
        first(&tenants, &shortened[..8 - rng.usize(..4)]),
        Some(distant)
    );
}

#[test]
fn a_clear_is_split_at_tenant_boundaries() {
    let tenants = even_tenants();
    for seed in 0..200 {
        let mut rng = Rng::with_seed(seed);
        let id = rng.i64(0..COUNT) * 2;
        let (begin, end) = (key(id, b"a"), key(id, b"b"));
        assert_eq!(split(&tenants, &begin, &end), [range(&begin, &end)]);

        let first = rng.i64(0..COUNT - 2);
        let last = rng.i64(first + 2..COUNT) * 2;
        let first = first * 2;
        let begin = key(first, rng.choice([b"".as_slice(), b"a"]).expect("a suffix"));
        let aligned = split(&tenants, &begin, &key(last, b""));
        assert_eq!(aligned.len() as i64, (last - first) / 2);
        assert_eq!(aligned[0].begin(), &begin);
        assert_eq!(
            aligned.last(),
            Some(&range(&key(last - 2, b""), &key(last - 1, b"")))
        );
        let partial = split(&tenants, &begin, &key(last, b"b"));
        assert_eq!(partial.len() as i64, (last - first) / 2 + 1);
        assert_eq!(
            partial.last(),
            Some(&range(&key(last, b""), &key(last, b"b")))
        );

        let with_system = split(&tenants, &begin, SYSTEM_KEY);
        assert_eq!(with_system.len() as i64, COUNT - first / 2 + 1);
        assert_eq!(with_system.last(), Some(&range(b"\xff", SYSTEM_KEY)));
        assert_eq!(
            split(&tenants, b"\xffa", SYSTEM_KEY),
            [range(b"\xffa", SYSTEM_KEY)]
        );
        assert!(split(&Tenants::default(), &key(id, b"a"), &key(id, b"b")).is_empty());
    }
}

#[test]
fn every_clear_keeps_its_position_when_it_is_split() {
    let tenants = even_tenants();
    let (begin, end) = (key(4, b"a"), key(4, b"b"));
    let far = key(1990, b"a");
    let (one, two, three) = (key(0, b""), key(2, b""), key(6, b""));
    let changes = [
        write(&one),
        clear(&begin, &end),
        write(&two),
        clear(&far, b"\xff\x01"),
        write(&three),
    ];
    let access = RawAccess::check(&tenants, changes.into_iter()).expect("the tenants exist");
    let positions: Vec<_> = access
        .splits
        .iter()
        .map(|split| (split.position, split.clears.len()))
        .collect();
    assert_eq!(positions, [(1, 1), (3, 6)]);
    assert_eq!(access.tenants, [0, 4, 2, 1990, 1992, 1994, 1996, 1998, 6]);
}

#[test]
fn raw_writes_need_a_known_tenant_and_leave_the_tenants_alone() {
    let tenants = even_tenants();
    let check = |changes: &[Change]| {
        let access = RawAccess::check(&tenants, changes.iter().copied());
        access.map(|access| access.splits.len())
    };
    let (known, unknown) = (key(2, b"x"), key(3, b"x"));
    let tenant = b"\xff/tenant/map/\0\0\0\0\0\0\0\x01";
    let every_tenant = clear(b"\xff/tenant/map/", b"\xff/tenant/map0");
    assert_eq!(check(&[write(&known)]), Ok(0));
    assert_eq!(check(&[write(&unknown)]), Err(Refusal::UnknownOwner));
    assert_eq!(check(&[write(b"short")]), Err(Refusal::UnknownOwner));
    assert_eq!(
        check(&[write(b"\x80\0\0\0\0\0\0\x01")]),
        Err(Refusal::UnknownOwner)
    );
    let stamped = |offset: i32| [known.as_slice(), &[0; 10], &offset.to_le_bytes()].concat();
    let (early, late) = (stamped(4), stamped(9));
    let stamp = |key| Change::StampKey { key, value: b"" };
    assert_eq!(check(&[stamp(&late)]), Ok(0));
    assert_eq!(check(&[stamp(&early)]), Err(Refusal::UnknownOwner));
    assert_eq!(check(&[write(tenant), every_tenant]), Ok(1));
    assert_eq!(
        check(&[write(&known), write(tenant)]),
        Err(Refusal::ChangesTenants)
    );
    assert_eq!(
        check(&[every_tenant, write(&known)]),
        Err(Refusal::ChangesTenants)
    );
    assert_eq!(check(&[every_tenant, clear(&known, &unknown)]), Ok(2));
    let other = |key| Change::Other { key };
    assert_eq!(check(&[other(&unknown)]), Ok(0));
    assert_eq!(check(&[other(tenant), write(&known)]), Ok(0));
    assert_eq!(
        check(&[every_tenant, other(&unknown)]),
        Err(Refusal::ChangesTenants)
    );
}

#[test]
fn an_inverted_clear_fails_in_its_turn() {
    let tenants = even_tenants();
    let (first, last, unknown) = (key(2, b"a"), key(4, b"b"), key(3, b"x"));
    let check = |changes: &[Change]| RawAccess::check(&tenants, changes.iter().copied()).err();
    let inverted = clear(&last, &first);
    assert_eq!(
        check(&[write(&first), inverted, write(&unknown)]),
        Some(Refusal::InvertedClear)
    );
    assert_eq!(
        check(&[write(&unknown), inverted]),
        Some(Refusal::UnknownOwner)
    );
}
