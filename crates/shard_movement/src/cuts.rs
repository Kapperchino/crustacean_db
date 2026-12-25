use bytes::Bytes;
use crustacean_core::key::KeyRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knowledge {
    Measured,
    Unmeasured,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub keys: KeyRange,
    pub knowledge: Knowledge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cut {
    pub shard: KeyRange,
    pub lines: Vec<Bytes>,
}

impl Cut {
    fn around(shard: &KeyRange, tenant: &KeyRange) -> Option<Self> {
        let inner = [tenant.begin(), tenant.end()]
            .into_iter()
            .filter(|line| shard.begin() < line && *line < shard.end());
        let lines: Vec<Bytes> = [shard.begin()]
            .into_iter()
            .chain(inner)
            .chain([shard.end()])
            .cloned()
            .collect();
        (lines.len() > 2).then(|| Self {
            shard: shard.clone(),
            lines,
        })
    }

    pub fn isolating(tenant: &KeyRange, first: &Piece, last: &Piece) -> Vec<Self> {
        let measured = [first, last]
            .iter()
            .all(|piece| piece.knowledge == Knowledge::Measured);
        let shards = match first.keys == last.keys {
            true => vec![&first.keys],
            false => vec![&first.keys, &last.keys],
        };
        shards
            .into_iter()
            .filter(|_| measured)
            .filter_map(|shard| Self::around(shard, tenant))
            .collect()
    }
}
