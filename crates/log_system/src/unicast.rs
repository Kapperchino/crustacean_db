use std::collections::{BTreeMap, BTreeSet};

use crustacean_core::version::Version;
use crustacean_runtime::host::Setting;

const UNREACHED: Version = Version(i64::MAX);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place(pub u16);

#[derive(Clone, Debug)]
pub struct Unconfirmed {
    pub version: Version,
    pub previous: Version,
    pub sent_to: Vec<Place>,
}

#[derive(Clone, Debug)]
pub struct Witness {
    pub place: Place,
    pub unconfirmed: Vec<Unconfirmed>,
}

#[derive(Debug)]
struct Journey {
    previous: Version,
    sent_to: BTreeSet<Place>,
    received_by: BTreeSet<Place>,
}

impl Journey {
    fn starting_at(previous: Version) -> Self {
        Self {
            previous,
            sent_to: BTreeSet::new(),
            received_by: BTreeSet::new(),
        }
    }

    fn lost_nowhere(&self, available: &BTreeSet<Place>) -> bool {
        self.sent_to
            .intersection(available)
            .all(|place| self.received_by.contains(place))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub known_committed: Version,
    pub durable: Version,
    pub last_place: Place,
}

pub fn recoverable(groups: &[Vec<Witness>], bounds: Bounds, setting: Setting) -> Version {
    let reached: Option<Vec<Version>> = groups
        .iter()
        .map(|witnesses| reached_by(witnesses, bounds))
        .collect();
    let agreed = reached.map(|reached| {
        let agreed = reached.into_iter().min().unwrap_or(UNREACHED);
        let believed = agreed >= bounds.durable && agreed != UNREACHED;
        assert!(
            setting == Setting::Real || believed,
            "every group reaches at least the durable version"
        );
        agreed
    });
    agreed.unwrap_or(bounds.known_committed)
}

fn reached_by(witnesses: &[Witness], bounds: Bounds) -> Option<Version> {
    let floor = bounds.known_committed;
    let available: BTreeSet<Place> = witnesses.iter().map(|witness| witness.place).collect();
    let journeys = witnesses
        .iter()
        .try_fold(BTreeMap::new(), |known, witness| {
            let mut above = witness
                .unconfirmed
                .iter()
                .filter(|unconfirmed| unconfirmed.version > floor)
                .peekable();
            above.peek().is_some().then(|| {
                above.fold(known, |mut known, unconfirmed| {
                    let mut destinations = unconfirmed.sent_to.iter();
                    assert!(
                        destinations.all(|place| *place <= bounds.last_place),
                        "a push is sent to logs that exist"
                    );
                    record(&mut known, witness.place, unconfirmed);
                    known
                })
            })
        })?;
    let chain = journeys.iter().scan(floor, |last, (version, journey)| {
        let connected = *last == floor || *last == journey.previous;
        (connected && journey.lost_nowhere(&available)).then(|| {
            *last = *version;
            *version
        })
    });
    Some(chain.last().unwrap_or(floor))
}

fn record(journeys: &mut BTreeMap<Version, Journey>, receiver: Place, unconfirmed: &Unconfirmed) {
    let journey = journeys
        .entry(unconfirmed.version)
        .or_insert_with(|| Journey::starting_at(unconfirmed.previous));
    journey.previous = unconfirmed.previous;
    journey.received_by.insert(receiver);
    journey.sent_to.extend(&unconfirmed.sent_to);
}
