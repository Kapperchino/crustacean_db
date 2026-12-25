use bytes::Bytes;
use crustacean_commit_proxy::{
    change::Change,
    scope::{Breach, Domain, Keyring, Scope},
    tenants::{TenantEntry, TenantLock, Tenants},
};
use crustacean_core::interval::Interval;

const PREFIX: &[u8] = b"\0\0\0\0\0\0\0\x05";
const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";

fn inside(suffix: &[u8]) -> Vec<u8> {
    [PREFIX, suffix].concat()
}

fn interval<'a>(begin: &'a [u8], end: &'a [u8]) -> Interval<'a> {
    Interval::new(begin, end).expect("the keys are ordered")
}

fn change_breach(change: Change<'_>) -> Option<Breach<'_>> {
    Scope::new(PREFIX).breach([change], [], [])
}

fn set(key: &[u8]) -> Change<'_> {
    Change::Set { key, value: b"" }
}

fn stamp(key: &[u8]) -> Change<'_> {
    Change::StampKey { key, value: b"" }
}

#[test]
fn a_tenant_transaction_stays_inside_its_prefix() {
    let (first, last) = (inside(b"a"), inside(b"b"));
    assert_eq!(change_breach(set(&first)), None);
    assert_eq!(change_breach(set(METADATA_VERSION)), None);
    assert_eq!(change_breach(set(b"other")), Some(Breach::Key(b"other")));
    let clear = |end| Change::clear(&first, end);
    assert_eq!(change_breach(clear(&last)), None);
    assert_eq!(change_breach(clear(b"x")), Some(Breach::ClearEnd(b"x")));
}

#[test]
fn an_inverted_clear_is_only_held_to_its_prefix() {
    let (first, last) = (inside(b"a"), inside(b"b"));
    assert_eq!(change_breach(Change::clear(&last, &first)), None);
    let left = Change::clear(&last, b"");
    assert_eq!(change_breach(left), Some(Breach::ClearEnd(b"")));
    let outside = Change::clear(b"x", &first);
    assert_eq!(change_breach(outside), Some(Breach::Key(b"x")));
    assert_eq!(change_breach(Change::clear(METADATA_VERSION, b"")), None);
}

#[test]
fn every_kind_of_mutation_is_held_to_the_prefix() {
    let first = inside(b"a");
    let other = |key| Change::Other { key };
    assert_eq!(change_breach(other(&first)), None);
    assert_eq!(change_breach(other(METADATA_VERSION)), None);
    assert_eq!(change_breach(other(b"x")), Some(Breach::Key(b"x")));
    let update = Change::Update {
        key: b"x",
        operand: b"",
    };
    assert_eq!(change_breach(update), Some(Breach::Key(b"x")));
}

#[test]
fn a_stamp_must_not_overwrite_the_prefix() {
    let with_offset =
        |offset: i32| inside(&[b"0123456789".as_slice(), &offset.to_le_bytes()].concat());
    assert_eq!(change_breach(stamp(&with_offset(8))), None);
    for offset in [7, 0, -1] {
        let key = with_offset(offset);
        let expected = Breach::Stamp { key: &key, offset };
        assert_eq!(change_breach(stamp(&key)), Some(expected));
        assert_eq!(stamp(&key).owner(), None);
    }
    assert_eq!(stamp(&with_offset(8)).owner(), Some(5));
}

#[test]
fn conflict_ranges_stay_inside_the_prefix_too() {
    let (first, last) = (inside(b"a"), inside(b"b"));
    let scope = Scope::new(PREFIX);
    let kept = interval(&first, &last);
    let version = interval(METADATA_VERSION, b"\xff/metadataVersion\0");
    let left = interval(&first, b"x");
    assert_eq!(scope.breach([], [kept, version], [kept, version]), None);
    assert_eq!(
        scope.breach([], [kept, left], [left]),
        Some(Breach::Read(left))
    );
    assert_eq!(scope.breach([], [kept], [left]), Some(Breach::Write(left)));
}

#[test]
fn a_write_is_encrypted_for_its_owner() {
    let mut tenants = Tenants::default();
    let key = inside(b"a");
    let domain = |tenants: &Tenants, change, keyring| Domain::of(change, tenants, keyring);
    assert_eq!(
        domain(&tenants, set(&key), Keyring::PerTenant),
        Domain::Default
    );
    tenants.add(&TenantEntry {
        id: 5,
        name: Bytes::from_static(b"five"),
        lock: TenantLock::Open,
        stored: Bytes::new(),
    });
    let clear = Change::clear(&key, b"x");
    assert_eq!(
        domain(&tenants, set(&key), Keyring::PerTenant),
        Domain::Tenant(5)
    );
    assert_eq!(
        domain(&tenants, set(&key), Keyring::Shared),
        Domain::Default
    );
    assert_eq!(
        domain(&tenants, set(b"short"), Keyring::PerTenant),
        Domain::Default
    );
    assert_eq!(domain(&tenants, clear, Keyring::PerTenant), Domain::Default);
    assert_eq!(
        domain(&tenants, set(b"\xffa"), Keyring::Shared),
        Domain::System
    );
}
