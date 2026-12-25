use std::rc::Rc;

use crustacean_coordination::{ask::Ask, store::Store};
use crustacean_runtime::{
    crew::Crew, event::Event, fault::Fault, host::Host, promise::Promised, tasks::checkpoint,
};
use futures::{
    Stream, StreamExt,
    future::{Either, select, select_all, try_join},
};

use crate::{
    archive::{Archive, Enrolment},
    enrolment::{BroadcastRequest, Reception, Term},
    follower::{Follower, FollowerRequest},
    recorder::Recorder,
    station::Station,
    transactions::{TransactionRequest, Transactions},
};

pub trait Requests<R>: Stream<Item = Result<R, Fault>> + Unpin + 'static {}

impl<R, S: Stream<Item = Result<R, Fault>> + Unpin + 'static> Requests<R> for S {}

pub struct Node<T: Station> {
    station: Rc<T>,
    archive: Archive<T>,
    reception: Reception<T>,
    follower: Follower<T>,
    transactions: Transactions<T>,
}

impl<T: Station> Node<T> {
    pub fn new(station: T) -> Rc<Self> {
        let station = Rc::new(station);
        let recorder = Recorder::new(station.clone());
        station
            .host()
            .report(Event::info(c"StartingConfigNode").detail(
                c"KVStoreAlreadyExists",
                i64::from(station.store().presence() as i32),
            ));
        Rc::new(Self {
            archive: Archive::new(station.clone()),
            reception: Reception::new(station.clone()),
            follower: Follower::new(station.clone(), recorder.clone()),
            transactions: Transactions::new(station.clone(), recorder),
            station,
        })
    }

    pub async fn serve(
        self: Rc<Self>,
        mut broadcasts: impl Requests<BroadcastRequest>,
        transactions: impl Requests<TransactionRequest>,
        follows: impl Requests<FollowerRequest>,
        compactions: impl Requests<Ask<i64, ()>>,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        let following = crew.launch(self.clone().serve_follows(follows));
        self.reception
            .serve(&mut broadcasts, Term::UntilReady)
            .await?;
        self.archive.keep_enrolment(Enrolment::Registered)?;
        self.archive.commit().await?;
        let serving: [Promised<()>; 4] = [
            crew.launch(self.clone().serve_broadcasts(broadcasts)),
            crew.launch(self.clone().serve_transactions(transactions)),
            crew.launch(self.clone().serve_compactions(compactions)),
            following,
        ];
        select_all(serving).await.0
    }

    pub async fn serve_broadcasts(
        self: Rc<Self>,
        mut broadcasts: impl Requests<BroadcastRequest>,
    ) -> Result<(), Fault> {
        self.reception.serve(&mut broadcasts, Term::Forever).await
    }

    pub async fn serve_transactions(
        self: Rc<Self>,
        mut requests: impl Requests<TransactionRequest>,
    ) -> Result<(), Fault> {
        while let Some(request) = self.next(&mut requests).await? {
            self.transactions.handle(request).await?;
        }
        Ok(())
    }

    pub async fn serve_follower(
        self: Rc<Self>,
        follows: impl Requests<FollowerRequest>,
        compactions: impl Requests<Ask<i64, ()>>,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        let following = crew.launch(self.clone().serve_follows(follows));
        let compacting = crew.launch(self.serve_compactions(compactions));
        try_join(following, compacting).await.map(|_| ())
    }

    async fn serve_follows(
        self: Rc<Self>,
        mut requests: impl Requests<FollowerRequest>,
    ) -> Result<(), Fault> {
        while let Some(request) = self.next(&mut requests).await? {
            self.follower.handle(request).await?;
        }
        Ok(())
    }

    async fn serve_compactions(
        self: Rc<Self>,
        mut requests: impl Requests<Ask<i64, ()>>,
    ) -> Result<(), Fault> {
        while let Some(request) = requests.next().await.transpose()? {
            self.follower.compact(request).await?;
            checkpoint().await;
        }
        Ok(())
    }

    async fn next<R>(&self, requests: &mut impl Requests<R>) -> Result<Option<R>, Fault> {
        checkpoint().await;
        match select(requests.next(), self.station.store().failure()).await {
            Either::Left((request, _)) => request.transpose(),
            Either::Right((failure, _)) => {
                failure.and_then(|()| Err(Fault::violated("a store only stops with an error")))
            }
        }
    }
}
