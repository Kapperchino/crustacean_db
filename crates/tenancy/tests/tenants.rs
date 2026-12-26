mod shelf;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Handle, Listed, Local, Span},
    configuration::{change_lock, configure},
    creation::{Creation, Limits, create, create_tenant, first_id, id_after, next_id},
    deed::Candour,
    entry::{Cleanup, Latch, LockWish, TenantEntry},
    kind::confirm_kind,
    lookup::{find_tenant, list_names},
    registration::{ClusterKind, Registration},
    removal::{remove, remove_tenant},
    renaming::{Renaming, Subject, rename, rename_tenant},
};
use futures::executor::block_on;
use shelf::{Draft, Fate, Shelf, id, text};

const LIMITS: Limits = Limits {
    tenants: 2,
    tombstone_versions: 100,
};
const MODE: &[u8] = b"\xff/conf/tenant_mode";

struct Town {
    shelf: Shelf,
    fate: Fate,
}

impl Town {
    fn standalone() -> Self {
        let town = Self {
            shelf: Shelf::default(),
            fate: Fate::default(),
        };
        town.shelf.put(MODE, text("1"));
        town
    }

    fn data_cluster() -> Self {
        let town = Self::standalone();
        let metacluster = Registration::of_management(text("meta"), id(7));
        town.shelf
            .register(metacluster.into_data_cluster(text("east"), id(8)).unwrap());
        town
    }

    fn draft(&self) -> Draft {
        self.shelf.draft(&self.fate)
    }

    fn book(&self) -> Book<Draft, Local> {
        Book::of(&self.draft())
    }

    fn create(&self, entry: TenantEntry) -> Result<Option<TenantEntry>, Fault> {
        let kind = ClusterKind::Standalone;
        let made = create_tenant(self.fate.clone(), self.draft(), entry, kind, LIMITS);
        block_on(made)
    }

    fn assign(&self, entry: TenantEntry) -> Result<Creation, Fault> {
        let draft = self.draft();
        let creation = block_on(create(draft.clone(), entry, ClusterKind::Data, LIMITS))?;
        self.save(&draft);
        Ok(creation)
    }

    fn discard(&self, tenant: i64) -> Result<(), Fault> {
        let draft = self.draft();
        block_on(remove(draft.clone(), tenant, ClusterKind::Data, LIMITS))?;
        self.save(&draft);
        Ok(())
    }

    fn save(&self, draft: &Draft) {
        block_on(crustacean_backup::database::Transaction::commit(draft)).unwrap();
    }

    fn remove(&self, name: &'static str, tenant: Option<i64>) -> Result<(), Fault> {
        block_on(remove_tenant(
            self.fate.clone(),
            self.draft(),
            text(name),
            tenant,
            ClusterKind::Standalone,
            LIMITS,
        ))
    }

    fn rename(&self, from: &'static str, to: &'static str) -> Result<(), Fault> {
        let names = Renaming {
            from: text(from),
            to: text(to),
        };
        let host = self.fate.clone();
        block_on(rename_tenant(host, self.draft(), names, None, LIMITS))
    }

    fn found(&self, name: &'static str) -> Option<TenantEntry> {
        let handle = Handle::Name(text(name));
        block_on(find_tenant::<_, Local>(self.draft(), handle)).unwrap()
    }

    fn members(&self, group: &'static str) -> Vec<i64> {
        block_on(self.book().members(group.as_bytes(), 9)).unwrap()
    }

    fn has_group(&self, group: &'static str) -> bool {
        let found = block_on(self.book().group(group.as_bytes()));
        found.unwrap().is_some()
    }

    fn count(&self) -> i64 {
        block_on(self.book().count()).unwrap()
    }

    fn cleanup(&self) -> Option<Cleanup> {
        block_on(self.book().cleanup()).unwrap()
    }

    fn is_buried(&self, tenant: i64) -> bool {
        block_on(self.book().tombstone(tenant)).unwrap().is_some()
    }
}

fn named(name: &'static str) -> TenantEntry {
    numbered(name, -1)
}

fn numbered(name: &'static str, id: i64) -> TenantEntry {
    TenantEntry {
        id,
        name: text(name),
        latch: Latch::Unlocked,
        holder: None,
        group: None,
        revision: 0,
    }
}

fn grouped(entry: TenantEntry, group: &'static str) -> TenantEntry {
    TenantEntry {
        group: Some(text(group)),
        ..entry
    }
}

fn code<T: std::fmt::Debug>(outcome: Result<T, Fault>) -> ErrorCode {
    outcome.expect_err("a refusal").code
}

#[test]
fn tenants_are_numbered_one_after_another() {
    let town = Town::standalone();
    let first = town.create(named("a")).unwrap().unwrap();
    let second = town.create(grouped(named("b"), "g")).unwrap().unwrap();
    assert_eq!([first.id, second.id], [1, 2]);
    assert_eq!(town.found("b"), Some(second));
    assert_eq!(town.count(), 2);
    assert_eq!(town.members("g"), [2]);
    assert!(town.has_group("g"));
    assert_eq!(town.fate.events(), ["CreatedTenant", "CreatedTenant"]);
}

#[test]
fn a_cluster_with_a_prefix_numbers_its_tenants_behind_it() {
    let town = Town::standalone();
    let prefix = crustacean_core::tuple::of_integer(3);
    town.shelf.put(b"\xff/tenant/idPrefix", prefix);
    let made = town.create(named("a")).unwrap().unwrap();
    assert_eq!(made.id, first_id(3) + 1);
}

#[test]
fn a_leap_skips_ids() {
    let town = Town::standalone();
    town.fate.misbehave(1);
    let next = block_on(next_id(town.fate.clone(), town.draft())).unwrap();
    assert_eq!(next, 2);
}

#[test]
fn ids_stay_within_their_prefix() {
    let fate = Fate::default();
    let last = first_id(3) + (1 << 48) - 1;
    assert_eq!(id_after(&fate, last - 1, 1), Ok(last));
    assert_eq!(
        code(id_after(&fate, last, 1)),
        ErrorCode::CLUSTER_NO_CAPACITY
    );
    assert_eq!(fate.events(), ["NoMoreTenantIds"]);
}

#[test]
fn a_name_belongs_to_one_tenant() {
    let town = Town::standalone();
    town.create(named("a")).unwrap();
    let again = town.create(named("a"));
    assert_eq!(code(again), ErrorCode::TENANT_ALREADY_EXISTS);
}

#[test]
fn reserved_names_are_refused() {
    let town = Town::standalone();
    let reserved = TenantEntry {
        name: Bytes::from_static(b"\xffa"),
        ..named("a")
    };
    assert_eq!(code(town.create(reserved)), ErrorCode::INVALID_TENANT_NAME);
    let reserved = TenantEntry {
        group: Some(Bytes::from_static(b"\xffg")),
        ..named("a")
    };
    assert_eq!(
        code(town.create(reserved)),
        ErrorCode::INVALID_TENANT_GROUP_NAME
    );
}

#[test]
fn a_full_cluster_takes_no_tenant() {
    let town = Town::standalone();
    town.create(named("a")).unwrap();
    town.create(named("b")).unwrap();
    assert_eq!(
        code(town.create(named("c"))),
        ErrorCode::CLUSTER_NO_CAPACITY
    );
    assert_eq!(town.count(), 2);
}

#[test]
fn a_used_prefix_is_refused() {
    let town = Town::standalone();
    let used = [&1i64.to_be_bytes()[..], b"key"].concat();
    town.shelf.put(&used, text("value"));
    assert_eq!(
        code(town.create(named("a"))),
        ErrorCode::TENANT_PREFIX_ALLOCATOR_CONFLICT
    );
}

#[test]
fn a_refused_commit_is_tried_again() {
    let town = Town::standalone();
    town.fate.refuse_commits(2);
    let made = town.create(named("a")).unwrap().unwrap();
    assert_eq!(made.id, 1);
    assert_eq!(town.fate.candour(), [Candour::Honest; 3]);
}

#[test]
fn a_cluster_answers_only_for_its_kind() {
    let town = Town::data_cluster();
    let confirm = |kind| block_on(confirm_kind(town.draft(), kind));
    assert_eq!(confirm(ClusterKind::Data), Ok(()));
    assert_eq!(
        code(confirm(ClusterKind::Standalone)),
        ErrorCode::INVALID_METACLUSTER_OPERATION
    );
    let disabled = Town::standalone();
    disabled.shelf.put(MODE, text("0"));
    assert_eq!(
        code(disabled.create(named("a"))),
        ErrorCode::TENANTS_DISABLED
    );
}

#[test]
fn the_last_tenant_takes_its_group_along() {
    let town = Town::standalone();
    town.create(grouped(named("a"), "g")).unwrap();
    town.create(grouped(named("b"), "g")).unwrap();
    town.remove("a", None).unwrap();
    assert_eq!(town.members("g"), [2]);
    assert!(town.has_group("g"));
    town.remove("b", Some(2)).unwrap();
    assert!(!town.has_group("g"));
    assert_eq!(town.count(), 0);
    assert_eq!(town.found("b"), None);
}

#[test]
fn only_a_known_empty_tenant_is_removed() {
    let town = Town::standalone();
    town.create(named("a")).unwrap();
    assert_eq!(code(town.remove("b", None)), ErrorCode::TENANT_NOT_FOUND);
    assert_eq!(code(town.remove("a", Some(9))), ErrorCode::TENANT_NOT_FOUND);
    let used = [&1i64.to_be_bytes()[..], b"key"].concat();
    town.shelf.put(&used, text("value"));
    assert_eq!(code(town.remove("a", None)), ErrorCode::TENANT_NOT_EMPTY);
}

#[test]
fn a_removed_tenant_leaves_a_tombstone() {
    let town = Town::data_cluster();
    town.assign(numbered("a", 5)).unwrap();
    town.discard(5).unwrap();
    assert_eq!(
        town.cleanup(),
        Some(Cleanup {
            erased_through: -1,
            next_version: 100,
            next_id: 5,
        })
    );
    assert!(town.is_buried(5));
    assert_eq!(town.assign(numbered("a", 5)), Ok(Creation::Buried));
}

#[test]
fn old_tombstones_are_erased_in_time() {
    let town = Town::data_cluster();
    town.discard(5).unwrap();
    town.fate.advance(50);
    town.discard(7).unwrap();
    assert_eq!(town.cleanup().unwrap().next_id, 5);
    town.fate.advance(50);
    town.discard(6).unwrap();
    assert_eq!(
        town.cleanup(),
        Some(Cleanup {
            erased_through: 5,
            next_version: 200,
            next_id: 7,
        })
    );
    assert_eq!(
        [5, 6, 7].map(|tenant| town.is_buried(tenant)),
        [false, true, true]
    );
    assert_eq!(
        code(town.assign(numbered("a", 5))),
        ErrorCode::TENANT_CREATION_PERMANENTLY_FAILED
    );
}

#[test]
fn an_existing_tenant_is_returned() {
    let town = Town::data_cluster();
    let entry = numbered("a", 5);
    assert_eq!(
        town.assign(entry.clone()),
        Ok(Creation::Created(entry.clone()))
    );
    assert_eq!(town.assign(entry.clone()), Ok(Creation::Existing(entry)));
}

#[test]
fn a_tenant_moves_between_groups() {
    let town = Town::standalone();
    let original = town.create(grouped(named("a"), "g")).unwrap().unwrap();
    let updated = grouped(original.clone(), "h");
    let draft = town.draft();
    block_on(configure(draft.clone(), original, updated.clone())).unwrap();
    town.save(&draft);
    assert_eq!(town.found("a"), Some(updated));
    assert!(!town.has_group("g") && town.has_group("h"));
    assert_eq!(town.members("h"), [1]);
}

#[test]
fn a_lock_answers_to_its_id() {
    let town = Town::standalone();
    town.create(named("a")).unwrap();
    let change = |latch, holder| {
        let draft = town.draft();
        let wish = LockWish {
            latch,
            id: id(holder),
        };
        block_on(change_lock(draft.clone(), 1, wish)).inspect(|()| town.save(&draft))
    };
    change(Latch::Locked, 4).unwrap();
    assert_eq!(town.found("a").unwrap().holder, Some(id(4)));
    assert_eq!(code(change(Latch::Unlocked, 5)), ErrorCode::TENANT_LOCKED);
    change(Latch::Unlocked, 4).unwrap();
    assert_eq!(town.found("a").unwrap().holder, None);
}

#[test]
fn a_tenant_takes_a_free_name() {
    let town = Town::standalone();
    town.create(named("a")).unwrap();
    town.create(named("b")).unwrap();
    assert_eq!(
        code(town.rename("a", "b")),
        ErrorCode::TENANT_ALREADY_EXISTS
    );
    assert_eq!(code(town.rename("c", "d")), ErrorCode::TENANT_NOT_FOUND);
    town.fate.refuse_commits(1);
    town.rename("a", "c").unwrap();
    assert_eq!(town.found("a"), None);
    assert_eq!(town.found("c").unwrap().id, 1);
}

#[test]
fn a_newer_configuration_outlives_a_rename() {
    let town = Town::data_cluster();
    let entry = TenantEntry {
        revision: 4,
        ..numbered("a", 5)
    };
    town.assign(entry).unwrap();
    let change = |revision| {
        let draft = town.draft();
        let names = Renaming {
            from: text("a"),
            to: text("b"),
        };
        let subject = Subject::Assigned { id: 5, revision };
        block_on(rename(draft.clone(), names, subject, LIMITS)).unwrap();
        town.save(&draft);
    };
    change(3);
    assert_eq!(town.found("b"), None);
    change(6);
    assert_eq!(town.found("b").unwrap().revision, 6);
}

#[test]
fn tenants_are_listed_by_name() {
    let town = Town::standalone();
    town.create(named("b")).unwrap();
    town.create(named("a")).unwrap();
    let span = Span {
        begin: text("a"),
        end: text("z"),
        rows: 9,
    };
    let listed = block_on(list_names(town.draft(), span.clone())).unwrap();
    let expected = [("a", 2), ("b", 1)].map(|(name, id)| Listed {
        name: text(name),
        id,
    });
    assert_eq!(listed, expected);
    let entries = block_on(town.book().tenants(span)).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0], numbered("a", 2));
}
