use std::{collections::HashMap, sync::Arc, time::Duration};

use crustacean_core::protocol::{Envelope, MAX_FRAME, Request, Response};
use futures::{SinkExt, StreamExt};
use tokio::{
    net::TcpStream,
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::cluster::Cluster;

const RECONNECT_DELAY: Duration = Duration::from_millis(50);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disconnected;

struct Call {
    request: Request,
    reply: oneshot::Sender<Response>,
}

enum Link {
    Up,
    Down,
}

#[derive(Clone)]
pub struct Connection(mpsc::UnboundedSender<Call>);

impl Connection {
    pub fn open(runtime: &Handle, cluster: Arc<Cluster>) -> Self {
        let (sender, calls) = mpsc::unbounded_channel();
        runtime.spawn(maintain(cluster, calls));
        Self(sender)
    }

    pub async fn attempt(&self, request: Request) -> Result<Response, Disconnected> {
        let (reply, response) = oneshot::channel();
        self.0
            .send(Call { request, reply })
            .map_err(|_| Disconnected)?;
        response.await.map_err(|_| Disconnected)
    }

    pub async fn persist(&self, request: Request) -> Response {
        let mut response = self.attempt(request.clone()).await;
        while response.is_err() {
            sleep(RECONNECT_DELAY).await;
            response = self.attempt(request.clone()).await;
        }
        response.unwrap_or(Response::Failed(
            crustacean_core::error::ErrorCode::INTERNAL_ERROR,
        ))
    }
}

async fn maintain(cluster: Arc<Cluster>, mut calls: mpsc::UnboundedReceiver<Call>) {
    while !calls.is_closed() {
        let connection = cluster.connection_string();
        let connecting = TcpStream::connect(connection.coordinator());
        match timeout(CONNECT_TIMEOUT, connecting).await {
            Ok(Ok(stream)) => converse(stream, &mut calls).await,
            Ok(Err(_)) | Err(_) => {
                sleep(RECONNECT_DELAY).await;
                cluster.refresh();
            }
        }
    }
}

async fn converse(stream: TcpStream, calls: &mut mpsc::UnboundedReceiver<Call>) {
    let _ = stream.set_nodelay(true);
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME)
        .new_codec();
    let (mut sink, mut frames) = Framed::new(stream, codec).split();
    let mut waiting: HashMap<u64, oneshot::Sender<Response>> = HashMap::new();
    let mut next_id = 0;
    let mut link = Link::Up;
    while let Link::Up = link {
        link = tokio::select! {
            call = calls.recv() => match call {
                None => Link::Down,
                Some(Call { request, reply }) => {
                    next_id += 1;
                    waiting.insert(next_id, reply);
                    match (Envelope { id: next_id, body: request }).encode() {
                        Ok(frame) => sink.send(frame).await.map_or(Link::Down, |_| Link::Up),
                        Err(_) => Link::Down,
                    }
                }
            },
            frame = frames.next() => {
                let envelope = frame
                    .and_then(Result::ok)
                    .and_then(|frame| Envelope::<Response>::decode(&frame).ok());
                match envelope {
                    None => Link::Down,
                    Some(Envelope { id, body }) => {
                        let _ = waiting.remove(&id).map(|reply| reply.send(body));
                        Link::Up
                    }
                }
            }
        };
    }
}
