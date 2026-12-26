use crustacean_runtime::{coded, event::Event};

use crate::{
    json::{Array, Object},
    reading::{Fields, Unreadable},
};

const UNKNOWN_URGENCY: i32 = 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reports {
    pub starting: Fields,
    pub shards: Fields,
    pub moving: Fields,
    pub in_flight: Vec<Fields>,
}

coded!(Reports {
    starting,
    shards,
    moving,
    in_flight
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Urgencies {
    pub no_copies_left: i32,
    pub one_copy_left: i32,
    pub two_copies_left: i32,
    pub unhealthy: i32,
    pub populating_region: i32,
    pub merging_shards: i32,
    pub redundant_team: i32,
    pub undesired_server: i32,
    pub healthy: i32,
    pub wiggling: i32,
    pub recovered_move: i32,
}

coded!(Urgencies {
    no_copies_left,
    one_copy_left,
    two_copies_left,
    unhealthy,
    populating_region,
    merging_shards,
    redundant_team,
    undesired_server,
    healthy,
    wiggling,
    recovered_move
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Missing,
    LastCopy,
    LastTwoCopies,
    Healing,
    PopulatingRegion,
    Repartitioning,
    Optimizing,
    RemovingServer,
    Healthy,
    Wiggling,
    Rebalancing,
    Unknown,
}

enum Health {
    Healthy,
    Unhealthy,
}

struct Diagnosis {
    health: Health,
    name: &'static str,
    description: Option<&'static str>,
}

impl Diagnosis {
    fn healthy(name: &'static str, description: impl Into<Option<&'static str>>) -> Self {
        Self {
            health: Health::Healthy,
            name,
            description: description.into(),
        }
    }

    fn unhealthy(name: &'static str, description: &'static str) -> Self {
        Self {
            health: Health::Unhealthy,
            name,
            description: Some(description),
        }
    }
}

impl State {
    fn of(urgency: i32, known: &Urgencies) -> Self {
        match urgency {
            urgency if urgency >= known.no_copies_left => Self::Missing,
            urgency if urgency >= known.one_copy_left => Self::LastCopy,
            urgency if urgency >= known.two_copies_left => Self::LastTwoCopies,
            urgency if urgency >= known.unhealthy => Self::Healing,
            urgency if urgency >= known.populating_region => Self::PopulatingRegion,
            urgency if urgency >= known.merging_shards => Self::Repartitioning,
            urgency if urgency >= known.redundant_team => Self::Optimizing,
            urgency if urgency >= known.undesired_server => Self::RemovingServer,
            urgency if urgency == known.healthy => Self::Healthy,
            urgency if urgency == known.wiggling => Self::Wiggling,
            urgency if urgency >= known.recovered_move => Self::Rebalancing,
            0.. => Self::Healthy,
            _ => Self::Unknown,
        }
    }

    fn diagnosis(self) -> Option<Diagnosis> {
        match self {
            Self::Missing => Some(Diagnosis::unhealthy(
                "missing_data",
                "No replicas remain of some data",
            )),
            Self::LastCopy => Some(Diagnosis::unhealthy(
                "healing",
                "Only one replica remains of some data",
            )),
            Self::LastTwoCopies => Some(Diagnosis::unhealthy(
                "healing",
                "Only two replicas remain of some data",
            )),
            Self::Healing => Some(Diagnosis::unhealthy(
                "healing",
                "Restoring replication factor",
            )),
            Self::PopulatingRegion => Some(Diagnosis::healthy(
                "healthy_populating_region",
                "Populating remote region",
            )),
            Self::Repartitioning => Some(Diagnosis::healthy(
                "healthy_repartitioning",
                "Repartitioning",
            )),
            Self::Optimizing => Some(Diagnosis::healthy(
                "optimizing_team_collections",
                "Optimizing team collections",
            )),
            Self::RemovingServer => Some(Diagnosis::healthy(
                "healthy_removing_server",
                "Removing storage server",
            )),
            Self::Healthy => Some(Diagnosis::healthy("healthy", None)),
            Self::Wiggling => Some(Diagnosis::healthy(
                "healthy_perpetual_wiggle",
                "Wiggling storage server",
            )),
            Self::Rebalancing => Some(Diagnosis::healthy("healthy_rebalancing", "Rebalancing")),
            Self::Unknown => None,
        }
    }

    fn copies(self, configured: i32) -> i32 {
        match self {
            Self::Missing => 0,
            Self::LastCopy => 1,
            Self::LastTwoCopies => 2,
            _ => configured,
        }
    }

    fn describe(self, copies: i32) -> Object {
        let object = match self.diagnosis() {
            Some(diagnosis) => Object::default()
                .with("healthy", matches!(diagnosis.health, Health::Healthy))
                .with("name", diagnosis.name)
                .with_some("description", diagnosis.description),
            None => Object::default(),
        };
        object.with("min_replicas_remaining", copies)
    }
}

struct Movement {
    urgency: i32,
    shards: i64,
}

impl Movement {
    const NONE: Self = Self {
        urgency: UNKNOWN_URGENCY,
        shards: 0,
    };

    fn urgency_beside(&self, team: i32, known: &Urgencies) -> i32 {
        match (self.urgency < known.redundant_team, self.shards) {
            (true, _) => self.urgency,
            (false, 1..) => team.max(known.merging_shards),
            (false, _) => team,
        }
    }
}

enum Region {
    Primary,
    Remote,
}

#[derive(Clone, Debug)]
pub struct DataState {
    pub document: Object,
    pub copies_remaining: i32,
    pub notices: Vec<Event>,
}

impl DataState {
    fn describe_movement(&mut self, moving: &Fields) -> Result<Movement, Unreadable> {
        let queued = moving.number::<i64>("InQueue")?;
        let size = moving.number::<i64>("AverageShardSize")?;
        let shards = moving.number::<i64>("InFlight")?;
        let urgency = moving.number("HighestPriority")?;
        if size >= 0 {
            let movement = Object::default()
                .with("in_queue_bytes", queued.wrapping_mul(size))
                .with("in_flight_bytes", shards.wrapping_mul(size))
                .with("total_written_bytes", moving.verbatim("BytesWritten")?)
                .with("highest_priority", urgency);
            self.document.put("moving_data", movement);
            self.document.put("average_partition_size_bytes", size);
        }
        Ok(Movement { urgency, shards })
    }

    fn describe_shards(&mut self, shards: &Fields) -> Result<(), Unreadable> {
        [
            ("total_kv_size_bytes", "TotalSizeBytes"),
            ("system_kv_size_bytes", "SystemSizeBytes"),
            ("partitions_count", "Shards"),
        ]
        .into_iter()
        .try_for_each(|(name, field)| {
            self.document.put(name, shards.verbatim(field)?);
            Ok(())
        })
    }

    fn describe_team(
        &mut self,
        team: &Fields,
        movement: &Movement,
        configured: i32,
        known: &Urgencies,
    ) -> Result<Object, Unreadable> {
        let region = match team.number::<i32>("Primary")? {
            0 => Region::Remote,
            _ => Region::Primary,
        };
        let urgency = movement.urgency_beside(team.number("HighestPriority")?, known);
        let state = State::of(urgency, known);
        let copies = state.copies(configured);
        let described = state.describe(copies);
        let tracker = Object::default()
            .with("primary", matches!(region, Region::Primary))
            .with("in_flight_bytes", team.verbatim("TotalBytes")?)
            .with("unhealthy_servers", team.verbatim("UnhealthyServers")?)
            .with("state", &described);
        let known_copies = self.copies_remaining.max(0);
        self.copies_remaining = match (region, copies) {
            (Region::Primary, _) => {
                self.document.put("state", described);
                known_copies + copies
            }
            (Region::Remote, 1..) => known_copies + 1,
            (Region::Remote, _) => self.copies_remaining,
        };
        Ok(tracker)
    }

    fn describe_active(
        &mut self,
        reports: &Reports,
        configured: i32,
        known: &Urgencies,
    ) -> Result<(), Unreadable> {
        let movement = match reports.moving.is_empty() {
            true => Movement::NONE,
            false => self.describe_movement(&reports.moving)?,
        };
        if !reports.shards.is_empty() {
            self.describe_shards(&reports.shards)?;
        }
        let trackers = reports
            .in_flight
            .iter()
            .filter(|team| !team.is_empty())
            .map(|team| self.describe_team(team, &movement, configured, known))
            .collect::<Result<Array, _>>()?;
        self.document.put("team_trackers", trackers);
        Ok(())
    }

    fn describe(
        &mut self,
        reports: &Reports,
        configured: i32,
        known: &Urgencies,
    ) -> Result<(), Unreadable> {
        let active = reports.starting.is_empty() || reports.starting.text("State")? == "Active";
        match active {
            true => self.describe_active(reports, configured, known),
            false => {
                let state = Object::default().with("name", "initializing").with(
                    "description",
                    "(Re)initializing automatic data distribution",
                );
                self.document.put("state", state);
                Ok(())
            }
        }
    }

    pub fn of(
        reports: &Reports,
        configured: i32,
        known: &Urgencies,
        copies_remaining: i32,
    ) -> Self {
        let mut state = Self {
            document: Object::default(),
            copies_remaining,
            notices: Vec::new(),
        };
        let failure = state.describe(reports, configured, known).err();
        state
            .notices
            .extend(failure.and_then(Unreadable::into_notice));
        state
    }
}
