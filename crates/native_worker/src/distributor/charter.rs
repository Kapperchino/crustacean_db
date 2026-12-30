use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_management::change::Migration as Planned;
use crustacean_native_database::{blueprint::Plan, transaction::NativeTransaction};
use crustacean_runtime::fault::Fault;
use crustacean_shard_teams::{
    builder::Side,
    locality::{Locality, ZONE},
    membership::TwinGoal,
    policy::Policy,
    roster::{Goals, MachineTeamGoal},
    tracker::Answer,
    wiggle::Migration,
};
use crustacean_wire::interface::settings::{EncryptionKind, StoreKind};

use super::settings::TeamGoals;

const CONFIGURATION: &[u8] = b"\xff/conf/";
const REPLICAS: &[u8] = b"storage_replicas";
const TWINS: &[u8] = b"tss_count";
const ENGINE: &[u8] = b"storage_engine";
const TWIN_ENGINE: &[u8] = b"tss_storage_engine";
const WIGGLE_ENGINE: &[u8] = b"perpetual_storage_wiggle_engine";
const WIGGLE_PLACES: &[u8] = b"perpetual_storage_wiggle_locality";
const ENCRYPTION: &[u8] = b"encryption_at_rest_mode";
const POLICY: &[u8] = b"storage_replication_policy";
const MOST_SETTINGS: usize = 1_000_000;
const VERSION: usize = 8;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
const AGGRESSIVE: Planned = Planned(2);

#[derive(Clone, Debug)]
pub struct Charter {
    pub team_size: usize,
    pub policy: Policy,
    pub datacenters: Vec<Bytes>,
    pub usable_regions: i32,
    pub engine: StoreKind,
    pub twin_engine: StoreKind,
    pub wiggle_engine: Option<StoreKind>,
    pub migration: Migration,
    pub encryption: EncryptionKind,
    wiggle_places: WigglePlaces,
    pub wiggle_speed: i32,
    pub twins: i32,
    pub settings: Vec<(Bytes, Bytes)>,
    goals: TeamGoals,
}

#[derive(Clone, Debug)]
enum WigglePlaces {
    Everywhere,
    Within(Vec<(Bytes, Bytes)>),
}

impl From<&Bytes> for WigglePlaces {
    fn from(value: &Bytes) -> Self {
        let places = value.split(|byte| *byte == b';').filter_map(|place| {
            let at = place.iter().position(|byte| *byte == b':')?;
            let [name, home] = [&place[..at], &place[at + 1..]].map(Bytes::copy_from_slice);
            Some((name, home))
        });
        match value.as_ref() {
            b"0" => Self::Everywhere,
            _ => Self::Within(places.collect()),
        }
    }
}

fn number(value: &Bytes) -> Result<usize, Fault> {
    let text = std::str::from_utf8(value).map_err(|_| UNREADABLE)?;
    text.parse().map_err(|_| UNREADABLE)
}

fn engine(value: &Bytes) -> Result<StoreKind, Fault> {
    let code = u32::try_from(number(value)?).map_err(|_| UNREADABLE)?;
    StoreKind::try_from(code).map_err(|_| UNREADABLE)
}

fn encryption(value: &Bytes) -> Result<EncryptionKind, Fault> {
    let code = u32::try_from(number(value)?).map_err(|_| UNREADABLE)?;
    EncryptionKind::try_from(code).map_err(|_| UNREADABLE)
}

fn policy(value: &Bytes) -> Result<Policy, Fault> {
    let encoded = value.get(VERSION..).ok_or(UNREADABLE)?;
    Policy::decode(&mut Bytes::copy_from_slice(encoded)).map_err(|_| UNREADABLE)
}

impl Charter {
    pub async fn read(transaction: &NativeTransaction, goals: TeamGoals) -> Result<Self, Fault> {
        let range = KeyRange::starting_with(Bytes::from_static(CONFIGURATION));
        let rows = transaction.scan(&range, MOST_SETTINGS).await?.complete()?;
        let rows: Vec<(Bytes, Bytes)> = rows.into_iter().map(|row| (row.key, row.value)).collect();
        let settings = rows.iter();
        let settings: BTreeMap<Bytes, Bytes> = settings
            .map(|(key, value)| (key.slice(CONFIGURATION.len()..), value.clone()))
            .collect();
        let database = transaction.database();
        let usual = &database.tuning().usual_roles;
        let plan = Plan::stored(database.host(), usual, &rows)?.blueprint();
        let team_size = number(settings.get(REPLICAS).ok_or(UNREADABLE)?)?;
        let usual = || Ok(Policy::across(team_size, ZONE, Policy::One));
        let regions = plan.regions.into_iter();
        Ok(Self {
            team_size,
            policy: settings.get(POLICY).map_or_else(usual, policy)?,
            datacenters: regions.map(|region| region.datacenter).collect(),
            usable_regions: plan.usable_regions,
            engine: settings.get(ENGINE).ok_or(UNREADABLE).and_then(engine)?,
            twin_engine: settings
                .get(TWIN_ENGINE)
                .map_or(Ok(StoreKind::SsdBtreeV2), engine)?,
            wiggle_engine: settings
                .get(WIGGLE_ENGINE)
                .map(engine)
                .transpose()?
                .filter(|kind| *kind != StoreKind::Absent),
            migration: match plan.migration {
                Planned::DISABLED => Migration::Disabled,
                AGGRESSIVE => Migration::Aggressive,
                Planned::GRADUAL => Migration::Gradual,
                _ => Migration::Unset,
            },
            encryption: settings
                .get(ENCRYPTION)
                .map_or(Ok(EncryptionKind::Disabled), encryption)?,
            wiggle_places: settings
                .get(WIGGLE_PLACES)
                .map_or(WigglePlaces::Everywhere, WigglePlaces::from),
            wiggle_speed: plan.wiggle_speed,
            twins: settings.get(TWINS).map_or(Ok(0), number)? as i32,
            settings: settings.into_iter().collect(),
            goals,
        })
    }

    pub fn description(&self) -> String {
        let settings = self.settings.iter();
        let shown = settings.map(|(name, value)| {
            let [name, value] = [name, value].map(|text| text.escape_ascii().to_string());
            format!("{name}={value}")
        });
        shown.collect::<Vec<_>>().join(" ")
    }

    pub fn twins_in(&self, side: Side) -> i32 {
        TwinGoal {
            desired: self.twins,
            regions: self.usable_regions,
            is_primary: Answer::from(side == Side::Primary),
        }
        .here()
    }

    pub fn is_remote(&self) -> bool {
        self.usable_regions > 1
    }

    pub fn wants_store(&self, kind: StoreKind) -> bool {
        kind == self.engine || Some(kind) == self.wiggle_engine
    }

    pub fn newest_engine(&self) -> StoreKind {
        self.wiggle_engine.unwrap_or(self.engine)
    }

    pub fn wiggles_everywhere(&self) -> bool {
        matches!(self.wiggle_places, WigglePlaces::Everywhere)
    }

    pub fn wiggle_locality(&self) -> String {
        let mut settings = self.settings.iter();
        let locality = settings.find(|(name, _)| name == WIGGLE_PLACES);
        locality.map_or("0".to_owned(), |(_, value)| {
            String::from_utf8_lossy(value).into_owned()
        })
    }

    pub fn wiggles(&self, locality: &Locality) -> bool {
        match &self.wiggle_places {
            WigglePlaces::Everywhere => true,
            WigglePlaces::Within(places) => {
                let mut places = places.iter();
                places.any(|(name, home)| locality.get(name) == Some(home))
            }
        }
    }

    pub fn places(&self, locality: &Locality) -> bool {
        let mut needed = self.policy.attributes().into_iter();
        needed.all(|name| locality.names(&name))
    }

    pub fn goals(&self) -> Goals {
        Goals {
            policy: self.policy.clone(),
            team_size: self.team_size,
            desired_per_server: self.goals.desired_per_server,
            most_per_server: self.goals.most_per_server,
            machine_teams: MachineTeamGoal::AsManyAsServerTeams,
            needed: BTreeSet::from_iter(self.policy.attributes()),
            attempts: self.goals.attempts,
            overlap_penalty: self.goals.overlap_penalty,
            extra_when_stuck: self.goals.relief as usize,
        }
    }
}
