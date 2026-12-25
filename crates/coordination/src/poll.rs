use std::collections::BTreeMap;

use crate::{
    coordinators::majority,
    identity::Identity,
    leader::{Leader, Route},
};

#[derive(Clone, Debug)]
pub enum Poll {
    Nobody,
    Favourite(Leader),
    Elected(Leader),
    Forwarded(Leader),
}

struct Support<'a> {
    votes: usize,
    leader: &'a Leader,
}

impl Poll {
    pub fn of(nominees: &[Option<Leader>]) -> Self {
        let present = || nominees.iter().flatten();
        let forwarded = present().find(|nominee| nominee.route == Route::Elsewhere);
        match (forwarded, Self::strongest(present())) {
            (Some(leader), _) => Self::Forwarded(leader.clone()),
            (None, None) => Self::Nobody,
            (None, Some(support)) if support.votes >= majority(nominees.len()) => {
                Self::Elected(support.leader.clone())
            }
            (None, Some(support)) => Self::Favourite(support.leader.clone()),
        }
    }

    fn strongest<'a>(nominees: impl Iterator<Item = &'a Leader>) -> Option<Support<'a>> {
        let supporters = nominees.fold(
            BTreeMap::<Identity, Support<'a>>::new(),
            |mut supporters, leader| {
                supporters
                    .entry(leader.person())
                    .or_insert(Support { votes: 0, leader })
                    .votes += 1;
                supporters
            },
        );
        supporters
            .into_values()
            .rev()
            .max_by_key(|support| support.votes)
    }
}
