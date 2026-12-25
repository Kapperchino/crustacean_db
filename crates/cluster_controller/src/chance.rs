use crustacean_runtime::host::{Host, Odds, Site};

const RATING: Site = Site {
    component: "ReplicationUtils",
    number: 191,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judgement {
    Sound,
    Perverse,
}

pub fn index_below(host: &impl Host, end: usize) -> usize {
    index_between(host, 0, end)
}

pub fn shuffle<T>(host: &impl Host, items: &mut [T]) {
    let end = items.len();
    (0..end).for_each(|index| items.swap(index, index_between(host, index, end)));
}

pub fn judgement(host: &impl Host) -> Judgement {
    match host.misbehaves(RATING, Odds::Usual) {
        true => Judgement::Perverse,
        false => Judgement::Sound,
    }
}

fn index_between(host: &impl Host, first: usize, end: usize) -> usize {
    host.between(first as i64..end as i64) as usize
}
