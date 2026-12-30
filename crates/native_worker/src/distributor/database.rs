use bytes::Bytes;
use crustacean_backup::database::{
    Database as Opening, Dialect as Tongue, Isolation as Regard, Privilege as Right, Row,
    Rows as Found, Selection as Choice, Transaction as Transacting,
};
use crustacean_core::{key::KeyRange, protocol::Direction as Heading, version::Version};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_shard_movement::{
    database::{Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction},
    identity::Id,
    region_map::{Boundary, Rows},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, TryFutureExt};

const MOST_ROWS: i32 = 1_000_000;
const SELF_CONFLICT: &[u8] = b"\xff/SC/";
const PERMITTED: &str = "a system transaction may touch every key";

#[derive(Clone)]
pub struct MoveDatabase(pub NativeDatabase);

#[derive(Clone)]
pub struct MoveTransaction(pub NativeTransaction);

fn right(privilege: Privilege) -> Right {
    match privilege {
        Privilege::FirstInLine => Right::FirstInLine,
        Privilege::ChangeSystemKeys => Right::SystemKeys,
        Privilege::ReadSystemKeys => Right::ReadSystemKeys,
        Privilege::ChangeLockedDatabase => Right::LockAware,
        Privilege::ReadLockedDatabase => Right::ReadLockAware,
    }
}

fn choice(selection: &Selection) -> Choice {
    Choice {
        begin: selection.begin.clone(),
        end: selection.end.clone(),
        rows: Some(selection.rows.unwrap_or(MOST_ROWS)),
        bytes: selection.bytes,
        least_rows: selection.bytes.map_or(1, |_| 2),
        isolation: match selection.isolation {
            Isolation::Serializable => Regard::Serializable,
            Isolation::Snapshot => Regard::Snapshot,
        },
        direction: match selection.direction {
            Direction::Forward => Heading::Forward,
            Direction::Backward => Heading::Reverse,
        },
    }
}

fn boundaries(rows: Vec<Row>) -> Vec<Boundary> {
    let rows = rows.into_iter();
    rows.map(|Row { key, value }| Boundary { key, value })
        .collect()
}

fn found(rows: Found) -> Rows {
    match rows {
        Found::Complete(rows) => Rows::Complete(boundaries(rows)),
        Found::Limited(rows) => Rows::Limited(boundaries(rows)),
    }
}

impl Database for MoveDatabase {
    type Transaction = MoveTransaction;

    fn begin(&self, dialect: Dialect) -> MoveTransaction {
        MoveTransaction(self.0.begin(match dialect {
            Dialect::Native => Tongue::Native,
            Dialect::ReadsItsWrites => Tongue::ReadsItsWrites,
        }))
    }

    fn spend(&self, _: Blank) {}
}

impl Transaction for MoveTransaction {
    fn direct(&self) -> Self {
        self.clone()
    }

    fn claim(&self, privilege: Privilege) {
        self.0.claim(right(privilege)).expect(PERMITTED);
    }

    fn hurry(&self, _: Priority) {}

    fn trace(&self, _: Id) {}

    fn get(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        self.0.get(key)
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let selected = self.0.select(&choice(selection));
        selected.map_ok(found).boxed_local()
    }

    fn read_version(&self) -> Operation<Version> {
        self.0.read_version()
    }

    fn set(&self, key: &Bytes, value: &Bytes) {
        self.0.set(key, value).expect(PERMITTED);
    }

    fn clear(&self, range: &KeyRange) {
        self.0.clear(range).expect(PERMITTED);
    }

    fn guard_reads(&self, range: &KeyRange) {
        self.0.guard_reads(range).expect(PERMITTED);
    }

    fn guard_writes(&self, range: &KeyRange) {
        self.0.guard_writes(range).expect(PERMITTED);
    }

    fn conflict_with_itself(&self) {
        let key = [SELF_CONFLICT, &Uid::random().to_bytes()].concat();
        let range = KeyRange::single(key.into());
        self.guard_reads(&range);
        self.guard_writes(&range);
    }

    fn commit(&self) -> Operation<()> {
        self.0.commit()
    }

    fn committed_version(&self) -> Version {
        self.0.committed_version()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.recover(fault)
    }

    fn reset(&self) {
        self.0.reset().expect(PERMITTED);
    }

    fn watch(&self, key: &Bytes) -> Operation<()> {
        self.0.watch(key)
    }
}
