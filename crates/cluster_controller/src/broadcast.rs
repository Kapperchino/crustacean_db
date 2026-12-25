use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    Subscribers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readership {
    Missed,
    Whole,
}

pub trait Newsroom {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn listen(&self);
    fn revision(&self) -> Operation<()>;
    fn subscription(&self) -> Operation<()>;
    fn address(&self, audience: Audience);
    fn send(&self) -> Operation<usize>;
    fn resubscribe(&self, readership: Readership);
    fn remind(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Issue {
    Delivered { missed: usize },
    Outdated,
    Oversubscribed,
}

pub struct Press<N> {
    pub newsroom: N,
    pub gathering: f64,
}

impl<N: Newsroom> Press<N> {
    pub async fn run(self) -> Result<(), Fault> {
        self.newsroom.listen();
        loop {
            let audience = self.gather().await?;
            self.newsroom.address(audience);
            self.newsroom.listen();
            let issue = self.publish().await?;
            self.follow_up(issue);
        }
    }

    async fn gather(&self) -> Result<Audience, Fault> {
        let news = select(self.newsroom.subscription(), self.newsroom.revision()).await;
        match news {
            Either::Right((revised, _)) => revised.map(|()| Audience::Everyone),
            Either::Left((subscribed, _)) => {
                subscribed?;
                self.collect().await
            }
        }
    }

    async fn collect(&self) -> Result<Audience, Fault> {
        let host = self.newsroom.host();
        let gathering = host.pause(self.gathering, Priority::DEFAULT_DELAY);
        match select(gathering, self.newsroom.revision()).await {
            Either::Left((elapsed, _)) => elapsed.map(|()| Audience::Subscribers),
            Either::Right((revised, _)) => revised.map(|()| Audience::Everyone),
        }
    }

    async fn publish(&self) -> Result<Issue, Fault> {
        let sent = self.newsroom.send();
        let news = select(self.newsroom.revision(), self.newsroom.subscription());
        match select(sent, news).await {
            Either::Left((missed, _)) => missed.map(|missed| self.deliver(missed)),
            Either::Right((Either::Left((revised, _)), _)) => revised.map(|()| Issue::Outdated),
            Either::Right((Either::Right((subscribed, _)), _)) => {
                subscribed.map(|()| Issue::Oversubscribed)
            }
        }
    }

    fn deliver(&self, missed: usize) -> Issue {
        let event = Event::info(c"DBInfoFinishBroadcast").detail(c"NotUpdated", missed);
        self.newsroom.host().report(event);
        Issue::Delivered { missed }
    }

    fn follow_up(&self, issue: Issue) {
        match issue {
            Issue::Delivered { missed: 0 } | Issue::Outdated => {}
            Issue::Delivered { .. } => {
                self.newsroom.resubscribe(Readership::Missed);
                self.newsroom.remind();
            }
            Issue::Oversubscribed => self.newsroom.resubscribe(Readership::Whole),
        }
    }
}
