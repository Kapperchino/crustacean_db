use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};

const RELABELING_REST: f64 = 2.0;
const FOLLOWING_REST: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mark {
    Cached,
    Uncached,
    Strange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Border {
    pub key: Bytes,
    pub mark: Mark,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cached {
    pub begin: Bytes,
    pub end: Bytes,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Inside,
    Outside,
}

pub fn cached(
    borders: impl IntoIterator<Item = Border>,
) -> impl Iterator<Item = Result<Cached, Fault>> {
    let mut side = Side::Outside;
    let mut begin = Bytes::new();
    borders
        .into_iter()
        .filter_map(move |Border { key, mark }| match (side, mark) {
            (Side::Outside, Mark::Cached) => {
                side = Side::Inside;
                begin = key;
                None
            }
            (Side::Inside, Mark::Uncached) | (Side::Outside, Mark::Strange) => {
                side = Side::Outside;
                Some(Ok(Cached {
                    begin: begin.clone(),
                    end: key,
                }))
            }
            (Side::Inside, Mark::Cached | Mark::Strange) | (Side::Outside, Mark::Uncached) => {
                Some(Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)))
            }
        })
}

pub trait Relabeling: Host {
    fn let_go(&self);
    fn triggered(&self) -> Operation<()>;
    fn renew(&self);
    fn read(&self) -> Operation<()>;
    fn borders(&self) -> Vec<Border>;
    fn relabel(&self, cached: &Cached);
    fn forget_servers(&self);
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn complain(&self, fault: Fault);
}

async fn relabel_once(relabeling: &impl Relabeling) -> Result<(), Fault> {
    relabeling.read().await?;
    cached(relabeling.borders())
        .try_for_each(|cached| cached.map(|cached| relabeling.relabel(&cached)))?;
    relabeling.forget_servers();
    relabeling
        .pause(RELABELING_REST, Priority::DEFAULT_DELAY)
        .await
}

async fn keep_relabeling(relabeling: &impl Relabeling) -> Result<(), Fault> {
    loop {
        relabeling.let_go();
        relabeling.pause(0.0, Priority::DEFAULT_DELAY).await?;
        awaited(relabeling.triggered()).await?;
        relabeling.renew();
        if let Err(fault) = relabel_once(relabeling).await {
            awaited(relabeling.recover(fault)).await?;
        }
    }
}

pub async fn relabel(relabeling: impl Relabeling) -> Result<(), Fault> {
    keep_relabeling(&relabeling)
        .await
        .inspect_err(|fault| relabeling.complain(*fault))
}

pub trait Following: Host {
    fn triggered(&self) -> Operation<()>;
    fn refresh(&self) -> Operation<()>;
    fn adopt(&self) -> Operation<()>;
    fn relax(&self);
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn back_off(&self) -> Operation<()>;
    fn complain(&self, fault: Fault);
}

async fn follow_once(following: &impl Following) -> Result<(), Fault> {
    following.adopt().await?;
    following
        .pause(FOLLOWING_REST, Priority::DEFAULT_DELAY)
        .await?;
    following.relax();
    Ok(())
}

async fn keep_following(following: &impl Following) -> Result<(), Fault> {
    loop {
        awaited(following.refresh()).await?;
        if let Err(fault) = follow_once(following).await {
            awaited(following.recover(fault)).await?;
            awaited(following.back_off()).await?;
        }
    }
}

pub async fn follow(following: impl Following) -> Result<(), Fault> {
    following.triggered().await?;
    keep_following(&following)
        .await
        .inspect_err(|fault| following.complain(*fault))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn border(key: &'static str, mark: Mark) -> Border {
        Border {
            key: Bytes::from(key),
            mark,
        }
    }

    fn range(begin: &'static str, end: &'static str) -> Cached {
        Cached {
            begin: Bytes::from(begin),
            end: Bytes::from(end),
        }
    }

    #[test]
    fn cached_ranges_lie_between_their_borders() {
        let borders = [
            border("a", Mark::Cached),
            border("b", Mark::Uncached),
            border("d", Mark::Cached),
            border("e", Mark::Uncached),
        ];
        let ranges: Result<Vec<_>, _> = cached(borders).collect();
        assert_eq!(ranges, Ok(vec![range("a", "b"), range("d", "e")]));
    }

    #[test]
    fn borders_have_to_alternate() {
        let open = [border("a", Mark::Cached), border("b", Mark::Cached)];
        let closed = [border("a", Mark::Uncached)];
        assert!(cached(open).any(|range| range.is_err()));
        assert!(cached(closed).any(|range| range.is_err()));
    }
}
