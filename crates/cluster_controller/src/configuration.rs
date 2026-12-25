use crate::{class::Fitness, locality::Label, policy::Policy, selection::Effort};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replication {
    pub required: usize,
    pub wanted: usize,
    pub policy: Policy,
}

impl Replication {
    pub fn desired(&self) -> usize {
        self.wanted.max(self.required)
    }

    pub fn minimal(&self) -> Self {
        Self {
            wanted: self.required,
            ..self.clone()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SatelliteMode {
    pub replicas: usize,
    pub data_centers: usize,
    pub policy: Policy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Satellite<'a> {
    pub data_center: Label<'a>,
    pub priority: i32,
    pub logs: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region<'a> {
    pub data_center: Label<'a>,
    pub priority: i32,
    pub satellite_logs: usize,
    pub satellites: Vec<Satellite<'a>>,
    pub mode: Option<SatelliteMode>,
    pub fallback: Option<SatelliteMode>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backups {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    OneRegion,
    ManyRegions,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Configuration<'a> {
    pub logs: Replication,
    pub remote_logs: Replication,
    pub storage: Policy,
    pub commit_proxies: usize,
    pub grv_proxies: usize,
    pub resolvers: usize,
    pub log_routers: usize,
    pub backups: Backups,
    pub extent: Extent,
    pub regions: Vec<Region<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expectations {
    pub log: Fitness,
    pub log_router: Fitness,
    pub commit_proxy: Fitness,
    pub grv_proxy: Fitness,
    pub resolver: Fitness,
    pub effort: Effort,
}

#[derive(Clone, Copy, Debug)]
pub struct RegionPair<'c, 'a> {
    pub primary: Option<&'c Region<'a>>,
    pub remote: Option<&'c Region<'a>>,
}

impl<'a> Configuration<'a> {
    pub fn regions_around(&self, data_center: Label) -> RegionPair<'_, 'a> {
        let mut regions = self.regions.iter().rev();
        let mut others = regions.clone();
        RegionPair {
            primary: regions.find(|region| region.data_center == data_center),
            remote: others.find(|region| region.data_center != data_center),
        }
    }

    pub fn satellite_mode<'r>(&self, region: Option<&'r Region<'a>>) -> Option<&'r SatelliteMode> {
        region
            .filter(|_| self.extent == Extent::ManyRegions)
            .and_then(|region| region.mode.as_ref())
    }
}

impl<'a> Region<'a> {
    pub fn satellite_priority(&self, data_center: Label) -> Option<i32> {
        let mut satellites = self.satellites.iter().rev();
        satellites
            .find(|satellite| satellite.data_center == data_center)
            .map(|satellite| satellite.priority)
    }

    pub fn has_satellite_in(&self, data_center: Label) -> bool {
        let mut satellites = self.satellites.iter();
        satellites.any(|satellite| satellite.data_center == data_center)
    }
}
