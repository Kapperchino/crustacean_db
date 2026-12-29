use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::Poll,
    time::Duration,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use futures::{StreamExt, poll};
use tokio::{
    io::{AsyncWriteExt, BufWriter, copy, sink},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
    task::JoinSet,
    time::timeout,
};
use tokio_util::codec::FramedRead;

use crate::{
    greeting::{Compatibility, Greeting, ProtocolVersion},
    identity::Identified,
    interface::common::{PingRequest, Void},
    packet::{Packet, PacketDecoder, packet},
    reply::{ReplyPromise, Request},
    uid::{TokenKind, Uid},
    value::{Member, Value},
};

const OUTBOX: usize = 1_024;
const MAILBOX: usize = 1_024;
const BUFFER: usize = 64 << 10;
const PATIENCE: Duration = Duration::from_secs(216);
const PING_TIMEOUT: Duration = Duration::from_secs(5);

pub const ENDPOINT_NOT_FOUND: Uid = Uid::well_known(0);
pub const PING: Uid = Uid::well_known(1);

pub trait Endpoints: Clone + Send + 'static {
    fn receive(self, peer: Peer, packet: Packet) -> impl Future<Output = Result<()>> + Send;
}

type Mailboxes = HashMap<Uid, mpsc::Sender<Packet>>;

#[derive(Clone)]
pub struct Peer {
    local: SocketAddr,
    outbox: mpsc::Sender<Bytes>,
    mailboxes: Arc<Mutex<Mailboxes>>,
}

pub struct Mailbox {
    token: Uid,
    packets: mpsc::Receiver<Packet>,
    mailboxes: Arc<Mutex<Mailboxes>>,
}

fn locked(mailboxes: &Mutex<Mailboxes>) -> MutexGuard<'_, Mailboxes> {
    mailboxes.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mailbox {
    pub fn token(&self) -> Uid {
        self.token
    }

    pub async fn next<M: Identified + Member>(&mut self) -> Result<M> {
        self.packets
            .recv()
            .await
            .context("the connection closed")?
            .decode()
    }
}

impl Drop for Mailbox {
    fn drop(&mut self) {
        locked(&self.mailboxes).remove(&self.token);
    }
}

#[derive(Clone, Copy)]
enum Vigil {
    Listening,
    Pinged,
    Ended,
}

impl Vigil {
    fn patience(self) -> Option<Duration> {
        match self {
            Self::Listening => Some(PATIENCE),
            Self::Pinged => Some(PING_TIMEOUT),
            Self::Ended => None,
        }
    }
}

#[derive(Default)]
struct Deliveries(JoinSet<Result<()>>);

impl Deliveries {
    async fn begin(
        &mut self,
        delivery: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Result<()> {
        let mut delivery = Box::pin(delivery);
        match poll!(&mut delivery) {
            Poll::Ready(outcome) => outcome?,
            Poll::Pending => {
                self.0.spawn(delivery);
            }
        }
        while let Some(finished) = self.0.try_join_next() {
            finished??;
        }
        Ok(())
    }
}

impl Peer {
    pub fn local(&self) -> SocketAddr {
        self.local
    }

    pub fn mailbox(&self) -> Mailbox {
        let token = Uid::random().as_reply();
        let (sender, packets) = mpsc::channel(MAILBOX);
        locked(&self.mailboxes).insert(token, sender);
        Mailbox {
            token,
            packets,
            mailboxes: self.mailboxes.clone(),
        }
    }

    pub async fn send<M: Identified + Member>(&self, token: Uid, message: &M) -> Result<()> {
        Ok(self.outbox.send(packet(token, message)).await?)
    }

    pub async fn answer<T: Identified + Value>(
        &self,
        reply: ReplyPromise<T>,
        outcome: Result<T, ErrorCode>,
    ) -> Result<()> {
        self.send(reply.token(), &outcome).await
    }

    pub async fn serve<R: Request, F: Future<Output = Result<R::Reply, ErrorCode>>>(
        &self,
        packet: Packet,
        respond: impl FnOnce(R) -> F,
    ) -> Result<()> {
        let request = packet.decode::<R>()?;
        let reply = request.reply();
        self.answer(reply, respond(request).await).await
    }

    async fn deliver(self, endpoints: impl Endpoints, packet: Packet) -> Result<()> {
        let mailbox = locked(&self.mailboxes).get(&packet.token).cloned();
        match (mailbox, packet.token) {
            (Some(mailbox), _) => {
                let _ = mailbox.send(packet).await;
                Ok(())
            }
            (None, PING) => {
                let ping = packet.decode::<PingRequest>()?;
                self.answer(ping.reply, Ok(Void {})).await
            }
            (None, token) => match token.kind() {
                TokenKind::Reply => Ok(()),
                TokenKind::Stream | TokenKind::WellKnown => endpoints.receive(self, packet).await,
            },
        }
    }

    async fn ping(&self) -> Result<()> {
        let reply = ReplyPromise::to(Uid::random().as_reply());
        self.send(PING, &PingRequest { reply }).await
    }

    async fn listen(self, incoming: OwnedReadHalf, endpoints: impl Endpoints) -> Result<()> {
        let mut packets = FramedRead::with_capacity(incoming, PacketDecoder, BUFFER);
        let mut deliveries = Deliveries::default();
        let mut vigil = Vigil::Listening;
        while let Some(patience) = vigil.patience() {
            vigil = match (timeout(patience, packets.next()).await, vigil) {
                (Ok(None), _) => Vigil::Ended,
                (Ok(Some(packet)), _) => {
                    let delivery = self.clone().deliver(endpoints.clone(), packet?);
                    deliveries.begin(delivery).await?;
                    Vigil::Listening
                }
                (Err(_), Vigil::Listening) => {
                    self.ping().await?;
                    Vigil::Pinged
                }
                (Err(elapsed), Vigil::Pinged | Vigil::Ended) => {
                    Err(elapsed).context("a client stopped responding")?
                }
            };
        }
        Ok(())
    }
}

async fn write(outgoing: OwnedWriteHalf, mut outbox: mpsc::Receiver<Bytes>) -> Result<()> {
    let mut outgoing = BufWriter::with_capacity(BUFFER, outgoing);
    let mut ready = Vec::new();
    while outbox.recv_many(&mut ready, OUTBOX).await > 0 {
        for packet in ready.drain(..) {
            outgoing.write_all(&packet).await?;
        }
        outgoing.flush().await?;
    }
    Ok(())
}

pub async fn converse(mut stream: TcpStream, endpoints: impl Endpoints) -> Result<()> {
    stream.set_nodelay(true)?;
    let local = stream.local_addr()?;
    let greeting = Greeting {
        protocol: ProtocolVersion::CURRENT,
        address: local,
        connection: 0,
    };
    stream.write_all(&greeting.encoded()).await?;
    let remote = Greeting::receive(&mut stream).await?;
    match remote.protocol.compatibility() {
        Compatibility::Incompatible => copy(&mut stream, &mut sink()).await.map(|_| ())?,
        Compatibility::Compatible => {
            let (incoming, outgoing) = stream.into_split();
            let (sender, outbox) = mpsc::channel(OUTBOX);
            let peer = Peer {
                local,
                outbox: sender,
                mailboxes: Arc::default(),
            };
            tokio::select! {
                closed = peer.listen(incoming, endpoints) => closed?,
                failed = write(outgoing, outbox) => failed?,
            }
        }
    }
    Ok(())
}
