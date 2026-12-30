use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_management::office::Office as Registrar;
use crustacean_metacluster::office::{Link, Neighbor, Office, Side, Standing, Territory};
use crustacean_native_database::{
    database::{NativeDatabase, Preferences},
    office::NativeOffice,
    record::{Record, parsed},
    transaction::NativeTransaction,
    tuning::Tuning,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, future::ready};

struct House(NativeDatabase);

impl Drop for House {
    fn drop(&mut self) {
        self.0.close();
    }
}

#[derive(Clone)]
pub struct NextDoor(Result<Rc<House>, Fault>);

impl NextDoor {
    fn at(database: &NativeDatabase, connection: &Bytes) -> Self {
        let house = |cluster| {
            let record = Rc::new(Record::from(cluster));
            let preferences = Preferences::default();
            Rc::new(House(NativeDatabase::with(
                database.network(),
                record,
                preferences,
            )))
        };
        Self(parsed(connection).map(house))
    }
}

impl Neighbor for NextDoor {
    type Transaction = NativeTransaction;

    fn open(&self) -> Operation<()> {
        ready(self.0.as_ref().map(|_| ()).map_err(|fault| *fault)).boxed_local()
    }

    fn begin(&self) -> NativeTransaction {
        let house = self.0.as_ref().expect("an open neighbor has a house");
        house.0.begin(Dialect::ReadsItsWrites)
    }
}

struct Tenure {
    office: NativeOffice,
    standing: RefCell<Standing>,
    home: RefCell<Option<NextDoor>>,
}

#[derive(Clone)]
pub struct Estate(Rc<Tenure>);

impl Estate {
    pub fn tuning(&self) -> &Tuning {
        self.0.office.database().tuning()
    }
}

impl From<NativeOffice> for Estate {
    fn from(office: NativeOffice) -> Self {
        Self(Rc::new(Tenure {
            office,
            standing: RefCell::default(),
            home: RefCell::default(),
        }))
    }
}

impl Hosted for Estate {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.office.host()
    }
}

impl Office for Estate {
    type Transaction = NativeTransaction;

    fn begin(&self, side: Side) -> NativeTransaction {
        match side {
            Side::Management => self.0.office.database().begin(Dialect::ReadsItsWrites),
            Side::Data => {
                let home = self.0.home.borrow();
                home.as_ref().expect("a data cluster is open").begin()
            }
        }
    }

    fn standing(&self) -> Result<Standing, Fault> {
        Ok(self.0.standing.borrow().clone())
    }

    fn keep(&self, standing: &Standing) {
        self.0.standing.replace(standing.clone());
        match standing.link {
            Link::Closed => drop(self.0.home.take()),
            Link::Open => {}
        }
    }

    fn open(&self) -> Operation<()> {
        let estate = self.clone();
        async move {
            let cluster = estate.standing()?.cluster;
            let cluster = cluster.ok_or_else(|| Fault::violated("a data cluster is known"))?;
            let home = estate.neighbor(&cluster.connection);
            home.open().await?;
            estate.adopt(home);
            Ok(())
        }
        .boxed_local()
    }
}

impl Territory for Estate {
    type Neighbor = NextDoor;

    fn neighbor(&self, connection: &Bytes) -> NextDoor {
        NextDoor::at(self.0.office.database(), connection)
    }

    fn adopt(&self, neighbor: NextDoor) {
        drop(self.0.home.replace(Some(neighbor)));
        self.0.standing.borrow_mut().link = Link::Open;
    }

    fn apart(&self) -> Self {
        Self::from(self.0.office.clone())
    }

    fn unique_id(&self) -> Uid {
        let [first, second] = Registrar::unique_id(&self.0.office).0;
        Uid { first, second }
    }
}
