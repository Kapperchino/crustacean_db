#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replication {
    pub team_size: i64,
    pub regions: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Staffing {
    pub present: i64,
    pub desired: i64,
    pub available: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Headcount {
    Usual,
    Invalid,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LargeTeams {
    pub custom: i64,
    pub lacking: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allotment {
    Fair,
    Exceeded,
    Unused,
}

impl Staffing {
    fn expected(&self) -> i64 {
        self.desired.min(self.available)
    }

    pub fn headcount(&self, replication: Replication) -> Headcount {
        let Replication { team_size, regions } = replication;
        let fewest = regions * team_size;
        let most = regions * self.expected();
        match self.present {
            present if present < fewest || present > most => Headcount::Invalid,
            _ => Headcount::Usual,
        }
    }

    pub fn large_teams(&self, replication: Replication) -> LargeTeams {
        let wanted = replication.regions == 1 && self.expected() > replication.team_size;
        match wanted {
            true => LargeTeams {
                custom: i64::from(self.present > replication.team_size),
                lacking: i64::from(self.present < self.expected()),
            },
            false => LargeTeams::default(),
        }
    }
}

impl LargeTeams {
    pub fn plus(self, other: Self) -> Self {
        Self {
            custom: self.custom + other.custom,
            lacking: self.lacking + other.lacking,
        }
    }

    pub fn allotment(self, limit: i64) -> Allotment {
        match self.lacking {
            _ if self.custom > limit => Allotment::Exceeded,
            1.. if self.custom < limit => Allotment::Unused,
            _ => Allotment::Fair,
        }
    }
}
