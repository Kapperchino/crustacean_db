use std::{
    convert::Infallible,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use crustacean_core::{error::ErrorCode, protocol::Outcome, store::Snapshot, version::Version};
use crustacean_wire::{greeting::Greeting, peer};
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{
    engine::{Engine, Proposal, StoreView},
    exchange,
    lookout::Lookouts,
    native::{Cluster, Gateway, describing},
};

const COMMIT_QUEUE: usize = 4_096;
const IDLE_COMMIT_INTERVAL: Duration = Duration::from_secs(2);
const FUTURE_VERSION_DELAY: Duration = Duration::from_secs(1);
const NATIVE_OPENING: u8 = Greeting::LEN as u8;

struct Submission {
    proposal: Proposal,
    reply: oneshot::Sender<Outcome>,
}

#[derive(Clone)]
pub struct Moment {
    pub version: Version,
    pub snapshot: Snapshot,
}

#[derive(Clone)]
pub struct Service {
    store: StoreView,
    commits: mpsc::Sender<Submission>,
    published: watch::Receiver<Version>,
    lookouts: Lookouts,
    reboot: Arc<Notify>,
}

impl Service {
    pub fn latest(&self) -> Version {
        self.store.latest()
    }

    pub fn now(&self) -> Result<Moment, ErrorCode> {
        let version = self.latest();
        self.store
            .at(version)
            .map(|snapshot| Moment { version, snapshot })
    }

    pub async fn at(&self, version: Version) -> Result<Snapshot, ErrorCode> {
        let mut published = self.published.clone();
        let reached = published.wait_for(|latest| *latest >= version);
        let _ = timeout(FUTURE_VERSION_DELAY, reached).await;
        self.store.at(version)
    }

    pub async fn reaching(&self, version: Version) -> Result<Moment, ErrorCode> {
        self.at(version.max(self.latest())).await?;
        self.now()
    }

    pub async fn until<T>(
        &self,
        mut inspect: impl FnMut(&Moment) -> Option<T>,
    ) -> Result<T, ErrorCode> {
        let mut found = None;
        self.published
            .clone()
            .wait_for(|version| {
                found = self.store.at(*version).ok().and_then(|snapshot| {
                    inspect(&Moment {
                        version: *version,
                        snapshot,
                    })
                });
                found.is_some()
            })
            .await
            .map_err(|_| ErrorCode::PROCESS_BEHIND)?;
        found.ok_or(ErrorCode::PROCESS_BEHIND)
    }

    pub async fn watch<T>(
        &self,
        keys: impl IntoIterator<Item = Bytes>,
        inspect: impl Fn(&Moment) -> Option<T>,
    ) -> Result<T, ErrorCode> {
        let lookout = self.lookouts.over(keys);
        let mut found = inspect(&self.now()?);
        while found.is_none() {
            lookout.alerted().await;
            found = inspect(&self.now()?);
        }
        found.ok_or(ErrorCode::PROCESS_BEHIND)
    }

    pub async fn commit(&self, proposal: Proposal) -> Result<Outcome, ErrorCode> {
        let (reply, outcome) = oneshot::channel();
        let queued = self.commits.send(Submission { proposal, reply }).await;
        match (queued, outcome.await) {
            (Ok(()), Ok(outcome)) => Ok(outcome),
            _ => Err(ErrorCode::COMMIT_UNKNOWN_RESULT),
        }
    }

    pub async fn reboot(&self) -> Infallible {
        self.reboot.notify_one();
        std::future::pending().await
    }
}

async fn converse(gateway: Gateway, stream: TcpStream) -> Result<()> {
    let mut opening = [0];
    stream.peek(&mut opening).await?;
    match opening {
        [NATIVE_OPENING] => peer::converse(stream, gateway).await,
        _ => exchange::converse(gateway.service().clone(), stream).await,
    }
}

async fn accept(gateway: Gateway, listener: &TcpListener) -> Result<Infallible> {
    let mut connections = JoinSet::new();
    loop {
        let (stream, _) = listener.accept().await?;
        connections.spawn(converse(gateway.clone(), stream));
        while connections.try_join_next().is_some() {}
    }
}

fn run_commits(
    mut engine: Engine,
    mut submissions: mpsc::Receiver<Submission>,
    published: watch::Sender<Version>,
) -> Result<()> {
    let runtime = Handle::current();
    let mut pending = Vec::new();
    let mut receive = |pending: &mut Vec<Submission>| {
        runtime.block_on(async {
            timeout(
                IDLE_COMMIT_INTERVAL,
                submissions.recv_many(pending, Engine::MAX_BATCH),
            )
            .await
        })
    };
    while !matches!(receive(&mut pending), Ok(0)) {
        let (proposals, replies): (Vec<_>, Vec<_>) = pending
            .drain(..)
            .map(|submission: Submission| (submission.proposal, submission.reply))
            .unzip();
        let outcomes = engine.commit(&proposals)?;
        published.send_replace(engine.read_version());
        replies
            .into_iter()
            .zip(outcomes)
            .for_each(|(reply, outcome)| {
                let _ = reply.send(outcome);
            });
    }
    Ok(())
}

async fn run_generation(listener: &TcpListener, log: &Path, cluster: Cluster) -> Result<()> {
    let mut engine = Engine::open(log)?;
    let address = listener.local_addr()?;
    let metadata = {
        let latest = engine.view().at(engine.read_version())?;
        describing(&cluster, address, &latest)
    };
    engine.announce(format!("crustacean:local@{address}"), metadata)?;
    let (commits, submissions) = mpsc::channel(COMMIT_QUEUE);
    let (publisher, published) = watch::channel(engine.read_version());
    let reboot = Arc::new(Notify::new());
    let service = Service {
        store: engine.view(),
        commits,
        published,
        lookouts: engine.lookouts(),
        reboot: reboot.clone(),
    };
    let mut writer =
        tokio::task::spawn_blocking(move || run_commits(engine, submissions, publisher));
    let gateway = Gateway::new(service, cluster);
    let stopped = tokio::select! {
        stopped = &mut writer => Some(stopped),
        failed = accept(gateway, listener) => match failed? {},
        () = reboot.notified() => None,
    };
    match stopped {
        Some(stopped) => stopped,
        None => writer.await,
    }
    .context("commit thread panicked")?
}

pub async fn serve(listener: TcpListener, log: PathBuf) -> Result<()> {
    let cluster = Cluster::new();
    loop {
        run_generation(&listener, &log, cluster).await?;
    }
}
