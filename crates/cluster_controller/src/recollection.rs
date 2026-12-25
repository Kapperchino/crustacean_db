use std::{convert::Infallible, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{actor::Actor, database::Row, wire::Reader};
use crustacean_commit_proxy::server::decode_tag;
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation, Setting},
};

use crate::{epoch::Succession, founding::Mandate, muster::Domicile, records::suffix};

const VERSION_EPOCH: &[u8] = b"\xff/versionEpoch";
const REQUIRED_VERSION: &[u8] = b"\xff/minRequiredCommitVersion";
const LOCALITIES: &[u8] = b"\xff/tagLocalityList/";
const SERVER_TAGS: &[u8] = b"\xff/serverTag/";
const FORMER_TAGS: &[u8] = b"\xff/serverTagHistory/";
const UNKNOWN: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Regions {
    pub primary: Locality,
    pub secondary: Locality,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Vantage {
    pub regions: Regions,
    pub committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub epoch: Option<i64>,
    pub end: Version,
    pub next: Version,
}

pub trait Annals: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn regions(&self) -> Regions;
    fn committed(&self) -> Version;
    fn observe(&self, vantage: Vantage);
    fn relocation(&self) -> Operation<()>;
    fn open(&self) -> Result<(), Fault>;
    fn read(&self, key: &'static [u8]) -> Operation<Option<Bytes>>;
    fn scan(&self, range: &KeyRange) -> Operation<Vec<Row>>;
    fn elapsed(&self) -> f64;
    fn end(&self) -> Version;
    fn gap(&self) -> i64;
    fn settle(&self, bounds: Bounds);
    fn configure(&self) -> Operation<()>;
    fn populate(&self, domiciles: &[Domicile]);
    fn mandate(&self) -> Result<Mandate, Fault>;
    fn list(&self, tags: &[Tag]);
    fn enter_metacluster(&self) -> Operation<()>;
    fn conclude(&self);
}

async fn follow<A: Annals>(annals: Rc<A>) -> Result<Infallible, Fault> {
    let mut committed = UNKNOWN;
    loop {
        let regions = annals.regions();
        committed = match committed {
            UNKNOWN => annals.committed(),
            known => known,
        };
        annals.observe(Vantage { regions, committed });
        annals.relocation().await?;
    }
}

fn number(value: &Bytes) -> Result<i64, Fault> {
    Ok(Reader::new(value).version()?.0)
}

fn domicile(row: &Row) -> Result<Domicile, Fault> {
    let mut key = Reader::new(suffix(&row.key, LOCALITIES)?);
    let data_center = match key.array()? {
        [0] => None,
        [_] => {
            let length = key.i32()? as usize;
            Some(Bytes::copy_from_slice(key.bytes(length)?))
        }
    };
    let [locality] = Reader::versioned(&row.value)?.array()?;
    Ok(Domicile {
        data_center,
        locality: Locality(i8::from_le_bytes([locality])),
    })
}

pub fn surviving(end: Version, mandate: Mandate, current: &[Row], former: &[Row]) -> Vec<Tag> {
    let kept = |tag: &Tag| match mandate {
        Mandate::Ordinary => true,
        Mandate::Forced { safe } => tag.locality == safe,
    };
    let decoded = |row: &Row| decode_tag(&row.value);
    let mut tags: Vec<Tag> = (end.0 > 0)
        .then_some(Tag::CACHE)
        .into_iter()
        .chain(current.iter().map(decoded).filter(kept))
        .chain(former.iter().map(decoded))
        .collect();
    tags.sort_unstable();
    tags.dedup();
    tags
}

pub struct Recollection<A> {
    pub annals: Rc<A>,
}

impl<A: Annals> Recollection<A> {
    pub async fn run(self) -> Result<(), Fault> {
        let annals = &self.annals;
        let _following = Actor::launch(follow(Rc::clone(annals)));
        annals.open()?;
        let bounds = self.bounds().await?;
        annals.settle(bounds);
        annals.configure().await?;
        let localities = self.subspace(LOCALITIES).await?;
        let domiciles = localities.iter().map(domicile);
        annals.populate(&domiciles.collect::<Result<Vec<_>, _>>()?);
        let current = self.subspace(SERVER_TAGS).await?;
        let mandate = annals.mandate()?;
        let former = self.subspace(FORMER_TAGS).await?;
        annals.enter_metacluster().await?;
        annals.list(&surviving(bounds.end, mandate, &current, &former));
        annals.conclude();
        Ok(())
    }

    fn subspace(&self, prefix: &'static [u8]) -> Operation<Vec<Row>> {
        self.annals
            .scan(&KeyRange::starting_with(Bytes::from_static(prefix)))
    }

    async fn number(&self, key: &'static [u8]) -> Result<Option<i64>, Fault> {
        self.annals
            .read(key)
            .await?
            .as_ref()
            .map(number)
            .transpose()
    }

    async fn bounds(&self) -> Result<Bounds, Fault> {
        let epoch = self.number(VERSION_EPOCH).await?;
        let required = self.number(REQUIRED_VERSION).await?.unwrap_or(UNKNOWN.0);
        let host = self.annals.host();
        let floor = match (host.setting(), epoch) {
            (Setting::Simulated, Some(epoch)) => {
                required.max((self.annals.elapsed() - epoch as f64) as i64)
            }
            _ => required,
        };
        let end = self.annals.end();
        let succession = Succession {
            previous_end: end,
            gap: self.annals.gap(),
            floor: Version(floor),
        };
        Ok(Bounds {
            epoch,
            end,
            next: succession.first_version(host),
        })
    }
}
