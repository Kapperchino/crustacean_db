mod town;

use crustacean_commit_proxy::{
    change::Change,
    metadata::{Occasion, Outcome, Viewer},
    server::{listing_key, tag_key},
    shards::{Placement, Shards},
    system::DATABASE_END,
    tenants::TenantIds,
    world::StateStore,
};
use crustacean_core::{
    error::ErrorCode, interval::Interval, key::successor, tag::Tag, version::Version,
};
use town::{
    COMMIT, Errand, GARBLED, JAMMED, Letter, Office, Reply, Town, apply, clear, hired, holders,
    packed, private, server, set, sets, staff, staffed, tag, tag_value, text, versioned,
};

fn tags(office: &Office, key: &[u8]) -> Vec<Tag> {
    office.catalog.shards.tags_at(key).to_vec()
}

#[test]
fn shards_follow_their_holders() {
    let mut office = staffed();
    assert_eq!(tags(&office, b"a"), [tag(1), tag(2)]);
    assert_eq!(tags(&office, b"m"), [tag(2), tag(3), tag(4)]);
    office.commit(&[
        set(b"\xff/keyServers/c", &holders(&[5], &[1])),
        set(b"\xff/keyServers/f", &holders(&[1, 2], &[])),
    ]);
    assert_eq!(tags(&office, b"b"), [tag(1), tag(2)]);
    assert_eq!(tags(&office, b"c"), [tag(1), tag(5)]);
    assert_eq!(tags(&office, b"f"), [tag(1), tag(2)]);
    office.commit(&[clear(b"\xff/keyServers/c", b"\xff/keyServers/n")]);
    assert_eq!(tags(&office, b"c"), [tag(1), tag(2)]);
    assert_eq!(tags(&office, b"m"), [tag(1), tag(2)]);
    assert_eq!(tags(&office, b"n"), [tag(2), tag(3), tag(4)]);
    let everywhere = Interval::new(b"", DATABASE_END).expect("the keys are ordered");
    let within = office.catalog.shards.tags_within(everywhere);
    assert_eq!(Vec::from_iter(within), [tag(1), tag(2), tag(3), tag(4)]);
}

#[test]
fn a_new_tag_reaches_every_shard_of_its_server() {
    let mut office = staffed();
    let Reply { letters, .. } = office.commit(&[set(&tag_key(server(2)), &tag_value(tag(9)))]);
    assert_eq!(
        letters,
        [
            Letter::Protocol(vec![tag(9)]),
            Letter::Set(
                vec![tag(9)],
                private(&tag_key(server(2))),
                tag_value(tag(9))
            ),
        ]
    );
    assert_eq!(tags(&office, b"a"), [tag(1), tag(9)]);
    assert_eq!(tags(&office, b"m"), [tag(3), tag(4), tag(9)]);
}

#[test]
fn a_removed_server_is_retired_and_told() {
    let mut office = staffed();
    let key = tag_key(server(5));
    let end = successor(&key);
    let Reply {
        outcome, letters, ..
    } = office.commit(&[clear(&key, &end)]);
    assert_eq!(outcome, Outcome::Applied);
    assert_eq!(
        letters,
        [Letter::Clear(vec![tag(5)], private(&key), private(&end))]
    );
    assert_eq!(
        office.clerk.errands(),
        [Errand::Retired {
            tag: tag(5),
            version: Version(100)
        }]
    );
    assert_eq!(office.town.get(&key), None);
    assert!(office.catalog.shards.servers.get(server(5)).is_none());
}

#[test]
fn a_removed_twin_is_announced_to_its_original() {
    let mut office = staffed();
    let listing = [server(7).encoded(), server(1).encoded()].concat();
    let mapping = [b"\xff/tss/", packed(server(1)).as_slice()].concat();
    let Reply { letters, .. } = office.commit(&[
        set(&mapping, &packed(server(7))),
        set(&listing_key(server(7)), &listing),
    ]);
    assert_eq!(
        letters,
        [Letter::Set(
            vec![tag(1)],
            private(&mapping),
            packed(server(7))
        )]
    );
    assert!(office.catalog.twins.contains_key(&server(1)));
    let (listed, tagged) = (listing_key(server(7)), tag_key(server(7)));
    let (listed_end, tagged_end) = (successor(&listed), successor(&tagged));
    let Reply { letters, .. } =
        office.commit(&[clear(&listed, &listed_end), clear(&tagged, &tagged_end)]);
    assert_eq!(
        letters,
        [Letter::Clear(
            vec![tag(1)],
            private(&tagged),
            private(&tagged_end)
        )]
    );
    assert_eq!(office.town.get(&listed), None);
}

#[test]
fn only_real_configuration_changes_restart_the_cluster() {
    let mut office = staffed();
    let logs = set(b"\xff/conf/logs", b"3");
    assert_eq!(office.commit(&[logs]).outcome, Outcome::Reconfigured);
    assert_eq!(office.commit(&[logs]).outcome, Outcome::Applied);
    let excluded = set(b"\xff/conf/excluded/1.2.3.4", b"");
    assert_eq!(office.commit(&[excluded]).outcome, Outcome::Applied);
    let included = clear(b"\xff/conf/excluded/", b"\xff/conf/excluded0");
    assert_eq!(office.commit(&[included]).outcome, Outcome::Applied);
    let reset = clear(b"\xff/conf/", b"\xff/conf0");
    assert_eq!(office.commit(&[reset]).outcome, Outcome::Reconfigured);
    assert_eq!(office.town.get(b"\xff/conf/logs"), None);
}

#[test]
fn recovery_reads_the_store_without_changing_it() {
    let mut office = staffed();
    let entry = [b"stored", &7i64.to_be_bytes()[..], b"name"].concat();
    let before = office
        .town
        .scan(Interval::new(b"", b"\xff\xff\xff").expect("ordered"));
    let changes = [
        set(b"\xff/tenant/map/\0\0\0\0\0\0\0\x07", &entry),
        set(b"\xff/dbLocked", b"locked"),
    ];
    let recovered = office.attempt(Occasion::Recovery, &changes);
    let outcome = recovered.expect("the store is valid").outcome;
    let after = office
        .town
        .scan(Interval::new(b"", b"\xff\xff\xff").expect("ordered"));
    assert_eq!(outcome, Outcome::Applied);
    assert_eq!(before, after);
    assert_eq!(office.catalog.tenants.id(b"name"), Some(7));
}

#[test]
fn tenants_are_added_renamed_and_removed() {
    let mut office = staffed();
    let key = |id: i64| [b"\xff/tenant/map/", &id.to_be_bytes()[..]].concat();
    let entry = |id: i64, name: &[u8]| [&id.to_be_bytes()[..], name].concat();
    let (first, second, third) = (key(1), key(2), key(300));
    office.commit(&[
        set(&first, &entry(1, b"a")),
        set(&second, &entry(2, b"locked b")),
        set(&third, &entry(300, b"c")),
    ]);
    let added = |id, name: &[u8]| Errand::TenantAdded {
        id,
        name: name.to_vec(),
    };
    assert_eq!(
        office.clerk.errands(),
        [added(1, b"a"), added(2, b"locked b"), added(300, b"c")]
    );
    let tenants = &office.catalog.tenants;
    assert_eq!(tenants.id(b"locked b"), Some(2));
    assert!(tenants.is_restricted(2) && !tenants.is_restricted(1));
    assert_eq!(
        Vec::from_iter(tenants.starting_at(&2i64.to_be_bytes())),
        [2, 300]
    );
    let Reply { letters, .. } = office.commit(&[clear(&second, b"\xff/tenant/map0")]);
    let everyone: Vec<Tag> = (1..=5).map(tag).collect();
    let removed = TenantIds {
        first: Some(2),
        end: None,
    };
    assert_eq!(office.clerk.errands(), [Errand::TenantsRemoved(removed)]);
    assert_eq!(
        letters,
        [Letter::Clear(
            everyone,
            [b"\xff", second.as_slice()].concat(),
            b"\xff\xff/tenant/map/\xff\xff".to_vec()
        )]
    );
    let tenants = &office.catalog.tenants;
    assert_eq!(tenants.id(b"a"), Some(1));
    assert_eq!(tenants.id(b"c"), None);
    assert!(!tenants.is_restricted(2) && !tenants.contains(300));
}

#[test]
fn backups_cover_the_metadata_version_while_used() {
    let mut office = staffed();
    let key = |begin: &[u8]| [b"\xff/logRanges/", &server(1).encoded()[..], begin].concat();
    let value = |end: &[u8]| versioned(&[&text(end), &text(b"destination")]);
    let (first, second) = (key(b"b"), key(b"x"));
    office.commit(&[set(&first, &value(b"d")), set(&second, &value(b"z"))]);
    let backed_up = |office: &Office, key: &[u8]| !office.catalog.backups.at(key).is_empty();
    assert!(backed_up(&office, b"c") && backed_up(&office, b"y") && !backed_up(&office, b"d"));
    assert!(backed_up(&office, b"\xff/metadataVersion"));
    office.commit(&[clear(&first, &successor(&first))]);
    assert!(!backed_up(&office, b"c") && backed_up(&office, b"\xff/metadataVersion"));
    office.commit(&[clear(b"\xff/logRanges/", b"\xff/logRanges0")]);
    assert_eq!(office.catalog.backups.regions(), 1);
}

#[test]
fn killing_storage_spares_the_safe_locality() {
    let mut office = staffed();
    let Reply { letters, .. } = office.commit(&[set(b"\xff/globals/killStorage", &[0])]);
    let key = private(b"\xff/globals/killStorage");
    assert_eq!(letters, [Letter::Set(vec![Tag::CACHE], key, vec![0])]);
}

fn cached_by(servers: &[u16]) -> Vec<u8> {
    let ids: Vec<u8> = servers.iter().flat_map(|id| id.to_le_bytes()).collect();
    versioned(&[&(servers.len() as u32).to_le_bytes(), &ids])
}

#[test]
fn cached_ranges_are_announced_to_the_servers_they_touch() {
    let mut office = staffed();
    let (begin, end) = (b"\xff/storageCache/c", b"\xff/storageCache/n");
    let (first, last) = (cached_by(&[7]), cached_by(&[]));
    let holders: Vec<Tag> = (1..=4).map(tag).collect();
    let letters = [
        Letter::Set(holders.clone(), private(begin), first.clone()),
        Letter::Set(holders, private(end), last.clone()),
    ];
    let (start, finish) = (set(begin, &first), set(end, &last));
    assert_eq!(office.commit(&[start, finish]).letters, letters);
    assert_eq!(office.commit(&[finish, start]).letters, letters);
    let audience = |office: &Office, key| office.catalog.audience(set(key, b""));
    assert_eq!(audience(&office, b"b"), [tag(1), tag(2)]);
    assert_eq!(audience(&office, b"c"), [tag(1), tag(2), Tag::CACHE]);
    assert_eq!(audience(&office, b"n"), [tag(2), tag(3), tag(4)]);
    let across = office.catalog.audience(clear(b"a", b"d"));
    assert_eq!(across, [tag(1), tag(2), Tag::CACHE]);
}

#[test]
fn a_cached_range_starts_at_the_key_with_servers() {
    let mut office = staffed();
    let (early, late) = (b"\xff/storageCache/c", b"\xff/storageCache/n");
    let (some, none) = (cached_by(&[7]), cached_by(&[]));
    for empty in [none.as_slice(), b""] {
        let backwards = [set(early, empty), set(late, &some)];
        assert_eq!(office.failure(&backwards), ErrorCode::INVERTED_RANGE);
        assert_eq!(office.commit(&[set(early, empty)]).letters, []);
    }
    assert_eq!(office.commit(&[set(late, &some)]).letters, []);
    let unpaired = [
        set(early, &some),
        set(late, &none),
        set(b"\xff/storageCache/x", &none),
    ];
    assert_eq!(office.commit(&unpaired).letters.len(), 2);
}

#[test]
fn an_inverted_clear_fails_once_its_end_is_a_system_key() {
    let mut office = staffed();
    assert_eq!(
        office.commit(&[clear(b"b", b"a")]).outcome,
        Outcome::Applied
    );
    for end in [b"\xff".as_slice(), b"\xff/conf/a"] {
        let inverted = clear(b"\xff/conf/b", end);
        assert_eq!(office.failure(&[inverted]), ErrorCode::INVERTED_RANGE);
    }
}

#[test]
fn a_clear_past_the_last_shard_is_refused() {
    let mut office = staffed();
    let everything = clear(b"\xff/keyServers/m", b"\xff/keyServers0");
    assert_eq!(office.failure(&[everything]), ErrorCode::INVERTED_RANGE);
}

#[test]
fn user_keys_are_never_metadata() {
    let mut office = staffed();
    let writes = [
        set(b"/conf/logs", b"3"),
        set(b"a", b"b"),
        clear(b"a", b"c"),
        Change::Other {
            key: b"\xff/conf/a",
        },
    ];
    let reply = office.commit(&writes);
    assert_eq!(reply.outcome, Outcome::Applied);
    assert_eq!(reply.letters, []);
    assert_eq!(office.town.get(b"a"), None);
    assert_eq!(office.clerk.errands(), []);
}

#[test]
fn a_checkpoint_is_announced_to_its_known_servers() {
    let mut office = staffed();
    let servers = [1, 9, 3].map(|number| server(number).encoded()).concat();
    let key = b"\xff/checkpoint/one";
    let told = |number| Letter::Set(vec![tag(number)], private(key), servers.clone());
    assert_eq!(
        office.commit(&[set(key, &servers)]).letters,
        [told(1), told(3)]
    );
    assert_eq!(office.failure(&[set(key, b"short")]), GARBLED);
}

#[test]
fn a_change_feed_is_announced_across_its_range() {
    let mut office = staffed();
    let feed = |begin: &[u8], end: &[u8]| versioned(&[&text(begin), &text(end), &[1]]);
    let key = b"\xff\x02/feed/one";
    let mut audience = |begin: &[u8], end: &[u8]| {
        let value = feed(begin, end);
        let letters = office.commit(&[set(key, &value)]).letters;
        let [Letter::Set(tags, told, _)]: [Letter; 1] = letters.try_into().expect("one letter")
        else {
            panic!("a feed is set")
        };
        assert_eq!(told, private(key));
        tags
    };
    assert_eq!(audience(b"a", b"b"), [tag(1), tag(2)]);
    assert_eq!(audience(b"a", b"n"), [tag(1), tag(2), tag(3), tag(4)]);
    assert_eq!(audience(b"m\0", b""), [tag(2), tag(3), tag(4)]);
    let backwards = feed(b"n", b"a");
    let inverted = office.failure(&[set(key, &backwards)]);
    assert_eq!(inverted, ErrorCode::INVERTED_RANGE);
}

#[test]
fn a_restore_advances_with_its_settings() {
    let mut office = staffed();
    let number = |version: i64| version.to_le_bytes();
    let (one, two) = (number(1), number(2));
    office.commit(&[
        set(b"\xff/applyMutationsBegin/name", &one),
        set(b"\xff/applyMutationsAddPrefix/name", b"added"),
        set(b"\xff/applyMutationsRemovePrefix/name", b"removed"),
        set(b"\xff/applyMutationsEnd/name", &two),
        set(b"\xff/applyMutationsEnd/other", &one),
    ]);
    let advanced =
        |name: &[u8], begin, end, added: &[u8], removed: &[u8]| Errand::RestoreAdvanced {
            name: name.to_vec(),
            begin: Version(begin),
            end: Version(end),
            added_prefix: added.to_vec(),
            removed_prefix: removed.to_vec(),
        };
    assert_eq!(
        office.clerk.errands(),
        [
            advanced(b"name", 1, 2, b"added", b"removed"),
            advanced(b"other", 0, 1, b"", b""),
        ]
    );
    office.commit(&[
        clear(b"\xff/applyMutationsEnd/a", b"\xff/applyMutationsEnd/o"),
        clear(b"\xff/applyMutationsEnd/o", b"\xff/applyMutationsEnd0"),
    ]);
    let forgotten = |first: &[u8], end: Option<&[u8]>| Errand::RestoresForgotten {
        first: first.to_vec(),
        end: end.map(<[u8]>::to_vec),
    };
    assert_eq!(
        office.clerk.errands(),
        [forgotten(b"a", Some(b"o")), forgotten(b"o", None)]
    );
    assert_eq!(office.town.get(b"\xff/applyMutationsEnd/name"), None);
    assert_eq!(office.town.get(b"\xff/applyMutationsEnd/other"), None);
}

#[test]
fn restored_versions_follow_their_keys() {
    let mut office = staffed();
    let name = server(1).encoded().to_vec();
    let key = |suffix: &[u8]| [b"\xff/applyMutationsKeyVersionMap/", &name[..], suffix].concat();
    let (first, last) = (key(b"a"), key(b"b"));
    office.commit(&[
        set(&first, &5i64.to_le_bytes()),
        set(b"\xff/applyMutationsKeyVersionMap/short", b"ignored"),
        clear(&first, &last),
        clear(&first, b"\xff/applyMutationsKeyVersionMap0"),
    ]);
    assert_eq!(
        office.clerk.errands(),
        [
            Errand::VersionSet {
                name: name.clone(),
                key: b"a".to_vec(),
                version: Version(5),
            },
            Errand::VersionsCleared {
                name: name.clone(),
                begin: b"a".to_vec(),
                end: b"b".to_vec(),
            },
        ]
    );
    assert_eq!(office.town.get(&first), None);
}

#[test]
fn a_quarantined_twin_is_announced_to_its_original() {
    let mut office = staffed();
    let listing = [server(7).encoded(), server(1).encoded()].concat();
    let key = [b"\xff/tssQ/", &server(7).encoded()[..]].concat();
    let end = successor(&key);
    let quarantined = office.commit(&[set(&listing_key(server(7)), &listing), set(&key, b"")]);
    assert_eq!(
        quarantined.letters,
        [Letter::Set(vec![tag(1)], private(&key), Vec::new())]
    );
    assert_eq!(
        quarantined.notices,
        [r#"Privatized("SendingPrivatized_TSSQuarantine")"#]
    );
    let released = office.commit(&[clear(&key, &end)]);
    assert_eq!(
        released.letters,
        [Letter::Clear(vec![tag(1)], private(&key), private(&end))]
    );
    assert_eq!(
        released.notices,
        [r#"Privatized("SendingPrivatized_ClearTSSQuarantine")"#]
    );
    for several in [
        clear(b"\xff/tssQ/", b"\xff/tssQ0"),
        clear(b"\xff/tss/", b"\xff/tss0"),
    ] {
        assert_eq!(office.failure(&[several]), ErrorCode::INTERNAL_ERROR);
    }
}

#[test]
fn an_invalid_value_fails_its_batch() {
    let mut office = staffed();
    let keys_of = |number| [b"\xff/serverKeys/", &server(number).encoded()[..], b"/a"].concat();
    let backup = [b"\xff/logRanges/", &server(1).encoded()[..], b"x"].concat();
    let backwards = versioned(&[&text(b"b"), &text(b"destination")]);
    let strangers = holders(&[8], &[]);
    let failures = [
        (listing_key(server(2)), b"short".to_vec(), GARBLED),
        (b"\xff/tenant/map/one".to_vec(), b"short".to_vec(), GARBLED),
        (keys_of(1), b"jam".to_vec(), JAMMED),
        (keys_of(8), b"1".to_vec(), ErrorCode::INTERNAL_ERROR),
        (backup, backwards, ErrorCode::INVERTED_RANGE),
        (
            b"\xff/keyServers/x".to_vec(),
            strangers,
            ErrorCode::INTERNAL_ERROR,
        ),
    ];
    for (key, value, failure) in failures {
        assert_eq!(office.failure(&[set(&key, &value)]), failure);
    }
}

#[test]
fn a_resolver_sees_shards_without_the_proxys_records() {
    let town = Town::default();
    let mut shards = Shards::new(town.clone());
    let mut resolve = |occasion, changes: &[Change]| {
        apply(&town, occasion, Viewer::Resolver(&mut shards), changes).expect("valid changes")
    };
    resolve(COMMIT, &sets(&staff()));
    let entry = [&3i64.to_be_bytes()[..], b"name"].concat();
    let tagged = tag_key(server(5));
    let feed = versioned(&[&text(b"a"), &text(b"n")]);
    let reply = resolve(
        COMMIT,
        &[
            set(b"\xff/keyServers/c", &holders(&[4], &[])),
            set(b"\xff\x02/feed/one", &feed),
            set(b"\xff/tenant/map/three", &entry),
            clear(&tagged, &successor(&tagged)),
            set(b"\xff/conf/logs", b"3"),
        ],
    );
    let told = |tags: std::ops::RangeInclusive<u16>, key: &[u8], value: &[u8]| {
        Letter::Set(tags.map(tag).collect(), private(key), value.to_vec())
    };
    assert_eq!(reply.outcome, Outcome::Reconfigured);
    assert_eq!(
        reply.letters,
        [
            told(1..=4, b"\xff\x02/feed/one", &feed),
            told(1..=5, b"\xff/tenant/map/three", &entry),
            Letter::Clear(vec![tag(5)], private(&tagged), private(&successor(&tagged))),
        ]
    );
    assert_eq!(shards.tags_at(b"c").to_vec(), [tag(4)]);
    assert!(shards.servers.get(server(5)).is_none());
    assert_eq!(town.get(&tagged), None);
}

#[test]
fn a_master_keeps_metadata_without_placing_shards() {
    let town = Town::default();
    let settle = |changes: &[Change]| apply(&town, COMMIT, Viewer::Master, changes);
    settle(&sets(&staff())).expect("valid changes");
    let feed = versioned(&[&text(b"a"), &text(b"n")]);
    let holders_of_cache = cached_by(&[7]);
    let cached = [
        set(b"\xff/storageCache/c", &holders_of_cache),
        set(b"\xff/storageCache/n", b""),
    ];
    let reply = settle(&cached).expect("valid changes");
    assert_eq!(reply.letters, []);
    let reply = settle(&[
        set(b"\xff\x02/feed/one", &feed),
        set(b"\xff/keyServers/x", &holders(&[8], &[])),
        clear(b"\xff/keyServers/m", b"\xff/keyServers/x"),
        set(b"\xff/coordinators", b"new"),
    ])
    .expect("valid changes");
    assert_eq!(reply.outcome, Outcome::Reconfigured);
    assert_eq!(reply.letters, []);
    assert_eq!(town.get(b"\xff/keyServers/m"), None);
    assert!(town.get(b"\xff/keyServers/x").is_some());
    assert_eq!(town.get(b"\xff/coordinators").as_deref(), Some(&b"new"[..]));
    let inverted = settle(&[clear(b"\xff/b", b"\xff/a")]);
    assert_eq!(inverted, Err(ErrorCode::INVERTED_RANGE));
}

fn published(office: &Office) -> Vec<String> {
    office.town.gazette()
}

#[test]
fn configuration_changes_are_published_with_the_value_they_replace() {
    let mut office = staffed();
    published(&office);
    let logs = |value| set(b"\xff/conf/logs", value);
    office.commit(&[set(b"unrelated", b""), logs(b"3"), logs(b"3"), logs(b"4")]);
    let overwrite = |position: usize, previous: Option<&[u8]>| {
        let occasion = COMMIT;
        format!(
            "{position} Overwrite {{ previous: {previous:?}, delivery: Sent, occasion: {occasion:?} }}"
        )
    };
    assert_eq!(
        published(&office),
        [overwrite(1, None), overwrite(3, Some(b"3"))]
    );
    office.commit(&[clear(b"\xff/conf/", b"\xff/conf0")]);
    assert_eq!(published(&office), ["0 Restart"]);
}

#[test]
fn metacluster_registration_is_published_without_a_restart() {
    let mut office = staffed();
    published(&office);
    let key = b"\xff/metacluster/clusterRegistration";
    office.commit(&[set(key, b"registered")]);
    office.commit(&[clear(key, b"\xff/metacluster/clusterRegistration0")]);
    assert_eq!(
        published(&office),
        ["0 Registration", "ClearMetaclusterRegistration"]
    );
}

#[test]
fn client_information_is_published_for_every_kind_of_change() {
    let mut office = staffed();
    published(&office);
    let (key, end) = (b"\xff\x02/fdbClientInfo/a", b"\xff\x02/fdbClientInfo/b");
    office.commit(&[set(key, b""), set(b"key", b""), clear(key, end)]);
    assert_eq!(published(&office), ["0 ClientInfo", "2 ClientInfo"]);
}

#[test]
fn versions_and_tenants_are_published_with_the_commit_version() {
    let mut office = staffed();
    published(&office);
    let key = |id: i64| [b"\xff/tenant/map/", &id.to_be_bytes()[..]].concat();
    let entry = [&7i64.to_be_bytes()[..], b"name"].concat();
    office.commit(&[
        set(b"\xff/minRequiredCommitVersion", &5i64.to_le_bytes()),
        set(&key(7), &entry),
        clear(&key(7), b"\xff/tenant/map0"),
    ]);
    assert_eq!(
        published(&office),
        [
            "MinRequiredCommitVersion Min=5 Current=100",
            "CommitProxyInsertTenant Tenant=name Id=7 Version=99",
            "CommitProxyEraseTenants BeginTenant=7 EndTenant=[not set] Version=99",
        ]
    );
}

#[test]
fn private_changes_are_noticed_before_they_are_sent() {
    let mut office = staffed();
    let tagged = tag_key(server(6));
    let owned = [b"\xff/serverKeys/", &server(1).encoded()[..], b"/k"].concat();
    let checkpoint = [server(1), server(9)].map(|id| id.encoded()).concat();
    published(&office);
    let reply = office.commit(&[
        set(&tagged, &tag_value(tag(6))),
        set(&owned, b"1"),
        set(b"\xff/checkpoint/c", &checkpoint),
        set(b"\xff/globals/lastEpochEnd", b""),
    ]);
    let id = server(1);
    let text = b"checkpoint";
    assert_eq!(
        reply.notices,
        [
            r#""SendingPrivatized_ServerTag""#.to_owned(),
            r#"Privatized("SendingPrivatized_ServerTag")"#.to_owned(),
            format!("ServerKeys {{ server: {id:?}, position: 1 }}"),
            format!("Checkpoint {{ server: {id:?}, position: 2, checkpoint: {text:?} }}"),
            r#""SendingPrivatized_GlobalKeys""#.to_owned(),
            r#"Privatized("SendingPrivatized_GlobalKeys")"#.to_owned(),
        ]
    );
    let (named, unknown) = (server(6).abbreviated(), server(9).abbreviated());
    assert_eq!(
        published(&office),
        [
            format!("ServerTag Server={named} Tag=0:6"),
            format!("CheckpointServerTagNotFound StorageServerID={unknown} Checkpoint=checkpoint"),
        ]
    );
}

#[test]
fn shards_with_unknown_tags_are_published_and_refused() {
    let mut office = Office::new();
    office.commit(&sets(&hired(1)));
    published(&office);
    let tags = |numbers: &[u16]| {
        let encoded: Vec<u8> = numbers.iter().flat_map(|id| tag(*id).encoded()).collect();
        [&(numbers.len() as u32).to_le_bytes()[..], &encoded].concat()
    };
    let shard = [
        &0x0FDB00B063010000u64.to_le_bytes()[..],
        &tags(&[1]),
        &tags(&[2]),
    ]
    .concat();
    let changes = [set(b"\xff/keyServers/", &shard)];
    assert_eq!(office.failure(&changes), ErrorCode::INTERNAL_ERROR);
    let owner = server(1);
    assert_eq!(
        published(&office),
        [
            "anonymous AttemptedToDecodeMissingTag".to_owned(),
            format!("anonymous TagUIDMap Tag=0:1 UID={owner}"),
            "anonymous SrcTag Tag=0:1".to_owned(),
            "anonymous DestTag Tag=0:2".to_owned(),
        ]
    );
    let refused = office.attempt(Occasion::Recovery, &changes);
    assert_eq!(refused, Err(ErrorCode::INTERNAL_ERROR));
    assert_eq!(
        published(&office),
        ["anonymous AttemptedToDecodeMissingDestTag Tag=0:2"]
    );
}
