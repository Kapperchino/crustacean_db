use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
    witness::witnessed,
};

use super::route::{FeedTrouble, Headway};
use crate::streaming::{Condition, pick};

const CANCELLED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_CANCELLED);

pub trait Follow: Host {
    fn begin(&self) -> Version;
    fn start_over(&self);
    fn find_range(&self) -> Operation<()>;
    fn locate(&self) -> Operation<()>;
    fn settle_places(&self) -> Result<usize, Fault>;
    fn replicas(&self, place: usize) -> Vec<Condition>;
    fn choose(&self, place: usize, replica: usize);
    fn stumble(&self) -> Option<Operation<()>>;
    fn await_replica(&self, place: usize) -> Operation<()>;
    fn read(&self) -> Operation<()>;
    fn let_go(&self);
    fn count_fatal(&self);
    fn end_mutations(&self, fault: Fault);
    fn end_progress(&self, fault: Fault);
    fn fall_behind(&self);
    fn forget(&self);
    fn lament_retry(&self, fault: Fault, headway: Headway);
    fn lament_end(&self, fault: Fault);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Following,
    Done,
}

async fn choose_servers(feed: &impl Follow, places: usize) -> Result<(), Fault> {
    let mut place = 0;
    while place < places {
        match pick(feed, feed.replicas(place)) {
            Some(replica) => {
                feed.choose(place, replica);
                place += 1;
                if let Some(stumbling) = feed.stumble() {
                    stumbling.await?;
                }
            }
            None => {
                feed.await_replica(place).await?;
                place = 0;
            }
        }
    }
    Ok(())
}

async fn attempt(feed: &impl Follow) -> Result<(), Fault> {
    awaited(feed.find_range()).await?;
    awaited(feed.locate()).await?;
    choose_servers(feed, feed.settle_places()?).await?;
    feed.read().await
}

fn abandon(feed: &impl Follow, fault: Fault) {
    match FeedTrouble::from(fault.code) {
        FeedTrouble::Popped => {
            feed.let_go();
            feed.count_fatal();
            feed.end_mutations(fault);
            feed.end_progress(fault);
        }
        FeedTrouble::Cancelled => {
            feed.let_go();
            feed.end_progress(CANCELLED);
        }
        _ => {}
    }
}

fn finish(feed: &impl Follow, fault: Fault) {
    feed.end_mutations(fault);
    feed.end_progress(CANCELLED);
    feed.let_go();
}

pub async fn follow(feed: impl Follow, shortest: f64) -> Result<(), Fault> {
    let mut pause = shortest;
    let mut stage = Stage::Following;
    while stage == Stage::Following {
        let before = feed.begin();
        feed.start_over();
        let attempted = witnessed(|fault| abandon(&feed, fault), attempt(&feed)).await;
        if let Err(fault) = attempted {
            let trouble = FeedTrouble::from(fault.code);
            if !matches!(trouble, FeedTrouble::Popped | FeedTrouble::Cancelled) {
                feed.fall_behind();
            }
            match trouble {
                FeedTrouble::Popped | FeedTrouble::Cancelled => Err(fault)?,
                FeedTrouble::Moved | FeedTrouble::Crowded => {
                    let headway = Headway::between(before, feed.begin());
                    feed.forget();
                    pause = trouble.pause(headway, pause, shortest);
                    feed.lament_retry(fault, headway);
                    feed.pause(pause, Priority::DEFAULT_DELAY).await?;
                }
                FeedTrouble::Finished => {
                    finish(&feed, fault);
                    stage = Stage::Done;
                }
                FeedTrouble::Fatal => {
                    feed.lament_end(fault);
                    finish(&feed, fault);
                    stage = Stage::Done;
                }
            }
        }
    }
    Ok(())
}
