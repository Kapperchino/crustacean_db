use std::{cmp::Reverse, collections::BTreeMap};

use crustacean_core::tag::Locality;

use crate::takeover::Site;

#[derive(Clone, Copy, Debug)]
pub struct Resident {
    pub locality: Locality,
    pub site: Site,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Regions {
    pub primary: Locality,
    pub remote: Locality,
}

impl Regions {
    pub fn seen_from_here(logs: impl IntoIterator<Item = Resident>) -> Self {
        let regional = logs.into_iter().filter(|log| log.locality.0 >= 0);
        let (here, elsewhere): (Vec<Resident>, Vec<Resident>) =
            regional.partition(|log| log.site == Site::Here);
        let home = by_population(&here).into_iter().next();
        let others = by_population(&elsewhere).into_iter();
        let mut ranked = home
            .into_iter()
            .chain(others.filter(|locality| Some(*locality) != home));
        let mut next = || ranked.next().unwrap_or(Locality::INVALID);
        Self {
            primary: next(),
            remote: next(),
        }
    }
}

fn by_population(logs: &[Resident]) -> Vec<Locality> {
    let populations = logs.iter().fold(BTreeMap::new(), |mut counts, log| {
        *counts.entry(log.locality).or_insert(0_usize) += 1;
        counts
    });
    let mut ranked: Vec<(Locality, usize)> = populations.into_iter().collect();
    ranked.sort_by_key(|(_, population)| Reverse(*population));
    ranked.into_iter().map(|(locality, _)| locality).collect()
}
