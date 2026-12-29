use bytes::Bytes;
use crustacean_encryption::json::{Json, Malformed, Spelling};

use crate::database_configuration::{Satellite, Spread};

const UNSET: i32 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unreadable;

impl From<Malformed> for Unreadable {
    fn from(_: Malformed) -> Self {
        Self
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Placement {
    pub datacenters: i32,
    pub zones: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Redundancy {
    pub spread: Spread,
    pub placement: Placement,
    pub fallback: Spread,
    pub fallback_placement: Placement,
}

const NOWHERE: Placement = Placement {
    datacenters: 0,
    zones: 0,
};
const NONE: Spread = Spread {
    replicas: 0,
    usable_datacenters: 0,
    anti_quorum: 0,
};

impl Default for Redundancy {
    fn default() -> Self {
        Self {
            spread: Spread {
                usable_datacenters: 1,
                ..NONE
            },
            placement: NOWHERE,
            fallback: NONE,
            fallback_placement: NOWHERE,
        }
    }
}

impl Redundancy {
    fn in_one(zones: i32) -> Self {
        Self {
            spread: Spread {
                replicas: zones,
                usable_datacenters: 1,
                anti_quorum: 0,
            },
            placement: Placement {
                datacenters: 0,
                zones,
            },
            ..Self::default()
        }
    }

    fn in_two(anti_quorum: i32) -> Self {
        let alone = Self::in_one(2);
        Self {
            spread: Spread {
                replicas: 4,
                usable_datacenters: 2,
                anti_quorum,
            },
            placement: Placement {
                datacenters: 2,
                zones: 2,
            },
            fallback: alone.spread,
            fallback_placement: alone.placement,
        }
    }

    fn named(mode: &[u8]) -> Result<Self, Unreadable> {
        match mode {
            b"one_satellite_single" => Ok(Self::in_one(1)),
            b"one_satellite_double" => Ok(Self::in_one(2)),
            b"one_satellite_triple" => Ok(Self::in_one(3)),
            b"two_satellite_safe" => Ok(Self::in_two(0)),
            b"two_satellite_fast" => Ok(Self::in_two(2)),
            _ => Err(Unreadable),
        }
    }

    fn read(region: &Json) -> Result<Self, Unreadable> {
        let mode = region
            .member("satellite_redundancy_mode")
            .and_then(Json::as_text);
        let named = mode.map(Self::named).transpose()?.unwrap_or_default();
        let or = |name: &str, usual: i32| number(region, name).unwrap_or(usual);
        let Self {
            spread, fallback, ..
        } = named;
        Ok(Self {
            spread: Spread {
                replicas: or("satellite_log_replicas", spread.replicas),
                usable_datacenters: or("satellite_usable_dcs", spread.usable_datacenters),
                anti_quorum: or("satellite_anti_quorum", spread.anti_quorum),
            },
            fallback: Spread {
                replicas: or("satellite_log_replicas_fallback", fallback.replicas),
                usable_datacenters: or(
                    "satellite_usable_dcs_fallback",
                    fallback.usable_datacenters,
                ),
                anti_quorum: or("satellite_anti_quorum_fallback", fallback.anti_quorum),
            },
            ..named
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionPlan {
    pub datacenter: Bytes,
    pub priority: i32,
    pub satellite_logs: i32,
    pub redundancy: Redundancy,
    pub satellites: Vec<Satellite>,
}

fn number(object: &Json, name: &str) -> Option<i32> {
    object.member(name)?.as_integer()
}

fn satellite(datacenter: &Json) -> Satellite {
    let id = datacenter.member("id").and_then(Json::as_text);
    Satellite {
        datacenter: Bytes::copy_from_slice(id.unwrap_or_default()),
        priority: number(datacenter, "priority").unwrap_or_default(),
        logs: number(datacenter, "satellite_logs").unwrap_or(UNSET),
    }
}

impl RegionPlan {
    fn read(region: &Json) -> Result<Self, Unreadable> {
        let datacenters = region.member("datacenters").and_then(Json::as_array);
        let (satellites, own): (Vec<_>, Vec<_>) = datacenters
            .unwrap_or_default()
            .iter()
            .partition(|datacenter| number(datacenter, "satellite") == Some(1));
        let [own] = <[&Json; 1]>::try_from(own).map_err(|_| Unreadable)?;
        let own = satellite(own);
        let mut satellites: Vec<_> = satellites.into_iter().map(satellite).collect();
        satellites.sort_by_key(|satellite| -i64::from(satellite.priority));
        Ok(Self {
            datacenter: own.datacenter,
            priority: own.priority,
            satellite_logs: number(region, "satellite_logs").unwrap_or(UNSET),
            redundancy: Redundancy::read(region)?,
            satellites,
        })
    }

    pub fn all(document: &[u8]) -> Result<Vec<Self>, Unreadable> {
        let document = Json::read(document, Spelling::Bytes)?;
        let regions = document.member("regions").and_then(Json::as_array);
        let regions = regions.unwrap_or_default().iter().map(Self::read);
        let mut regions = regions.collect::<Result<Vec<_>, _>>()?;
        regions.sort_by_key(|region| -i64::from(region.priority));
        Ok(regions)
    }
}
