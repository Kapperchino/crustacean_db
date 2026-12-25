use anyhow::Result;
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    protocol::{Envelope, MAX_FRAME, Request, Response},
    version::Version,
};
use futures::{SinkExt, StreamExt};
use tokio::{net::TcpStream, sync::mpsc, task::JoinSet};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{query::answer, service::Service};

const RESPONSE_QUEUE: usize = 1_024;

async fn respond(service: Service, request: Request) -> Response {
    match request {
        Request::ReadVersion => Response::ReadVersion(service.latest()),
        Request::Reboot => match service.reboot().await {},
        Request::Read { version, query } => service
            .at(version)
            .await
            .map_or_else(Response::Failed, |snapshot| answer(&snapshot, &query)),
        Request::Commit(request) => service
            .commit(request.into())
            .await
            .map_or_else(Response::Failed, Response::from),
        Request::Watch {
            key,
            known,
            version,
        } => watch(&service, key, known, version)
            .await
            .map_or_else(Response::Failed, Response::Changed),
    }
}

async fn watch(
    service: &Service,
    key: Bytes,
    known: Option<Bytes>,
    version: Version,
) -> Result<Version, ErrorCode> {
    service.reaching(version).await?;
    service
        .watch([key.clone()], |moment| {
            (moment.snapshot.get(&key) != known.as_ref()).then_some(moment.version)
        })
        .await
}

pub async fn converse(service: Service, stream: TcpStream) -> Result<()> {
    stream.set_nodelay(true)?;
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME)
        .new_codec();
    let (mut sink, mut frames) = Framed::new(stream, codec).split();
    let (responses, mut outbox) = mpsc::channel::<Envelope<Response>>(RESPONSE_QUEUE);
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        while let Some(response) = outbox.recv().await {
            sink.send(response.encode()?).await?;
        }
        Ok::<_, anyhow::Error>(())
    });
    while let Some(frame) = frames.next().await {
        let Envelope { id, body } = Envelope::<Request>::decode(&frame?)?;
        let (service, responses) = (service.clone(), responses.clone());
        tasks.spawn(async move {
            let body = respond(service, body).await;
            Ok(responses.send(Envelope { id, body }).await?)
        });
        while tasks.try_join_next().is_some() {}
    }
    Ok(())
}
