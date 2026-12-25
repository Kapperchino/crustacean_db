use std::rc::Rc;

use crate::{
    identity::{Id, describe},
    reports::NOTHING,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Side {
    Remote,
    Primary,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Team {
    servers: Rc<[Id]>,
    side: Side,
}

impl Team {
    pub fn new(servers: &[Id], side: Side) -> Self {
        assert!(servers.is_sorted(), "the servers of a team are sorted");
        Self {
            servers: servers.into(),
            side,
        }
    }

    pub fn assembled(servers: &[Id], side: Side) -> Self {
        let mut sorted = servers.to_vec();
        sorted.sort();
        Self {
            servers: sorted.into(),
            side,
        }
    }

    pub fn servers(&self) -> &[Id] {
        &self.servers
    }

    pub fn side(&self) -> Side {
        self.side
    }

    pub fn without(&self, server: Id) -> Option<Self> {
        self.servers.contains(&server).then(|| Self {
            servers: self
                .servers
                .iter()
                .copied()
                .filter(|member| *member != server)
                .collect(),
            side: self.side,
        })
    }
}

pub fn describe_teams(teams: &[Team]) -> String {
    let servers = teams.iter().map(|team| describe(&team.servers));
    match teams {
        [] => NOTHING.to_owned(),
        _ => servers.collect::<Vec<_>>().join(","),
    }
}
