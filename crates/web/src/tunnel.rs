use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_runtime::{
    actor::Actor,
    deadline::within,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    allowance::Unlimited,
    connection::Network,
    destination::{Destination, Security},
    exchange::Line,
    faults::{CONNECTION_FAILED, NOT_ACCEPTED, UNAUTHORIZED},
    message::{Headers, Request, Response, Verb},
    retrying::{Backoff, TOO_MANY_REQUESTS, is_worth_retrying, requested_seconds},
};

const REQUEST_SECONDS: f64 = 60.0;
const LONGEST_WAIT_SECONDS: f64 = 60.0;
const ACCEPTED: i32 = 200;

pub async fn tunnel<N: Network>(
    network: &N,
    destination: &Destination,
    proxy: &Destination,
) -> Result<N::Connection, Fault> {
    let mut addresses = network.resolve(destination).await?;
    let chosen = network.host().between(0..addresses.len() as i64);
    let address = addresses.swap_remove(chosen as usize);
    let connection = network.connect(proxy, Security::Open).await?;
    ask_proxy(network, &connection, destination).await?;
    network.secure(connection, address).await
}

fn introduction(destination: &Destination) -> Request {
    let resource = destination.to_string();
    let mut headers = Headers::default();
    headers.set("Host", resource.clone());
    headers.set("Accept", "application/xml");
    headers.set("Proxy-Connection", "Keep-Alive");
    Request {
        verb: Verb::Connect,
        resource: resource.into(),
        headers,
        content: Bytes::new(),
    }
}

async fn ask_proxy<N: Network>(
    network: &N,
    connection: &N::Connection,
    destination: &Destination,
) -> Result<(), Fault> {
    let host = network.host();
    let request = introduction(destination);
    let (mut tries, mut backoff) = (1, Backoff::default());
    let mut refused = true;
    while refused {
        let line = Line {
            network: network.clone(),
            connection: connection.clone(),
            allowance: Rc::new(Unlimited),
            sent: Rc::new(Cell::new(0)),
        };
        let asked = Actor::launch(line.exchange(request.clone()));
        let answer = within(host, REQUEST_SECONDS, asked).await;
        if let Err(fault) = answer {
            host.report(Event::info(c"ProxyRequestFailed").unnamed().because(fault));
        }
        refused = match &answer {
            Ok(response) => response.status != ACCEPTED,
            Err(_) => true,
        };
        match refused {
            true => {
                let is_transient = answer.as_ref().map_or(true, is_worth_retrying);
                let retry = match is_transient && tries < network.knobs().connect_tries {
                    true => Retry::Allowed,
                    false => Retry::Exhausted,
                };
                complain(host, &answer, tries, retry, &mut backoff).await?;
                tries +=
                    i64::from(!answer.is_ok_and(|response| response.status == TOO_MANY_REQUESTS));
            }
            false => host.mention(
                Event::new(Severity::Debug, c"ProxyRequestSuccess").unnamed(),
                |event| {
                    event
                        .detail(c"RemoteHost", destination.host.clone())
                        .detail(c"RemoteService", destination.service.clone())
                },
            ),
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Retry {
    Allowed,
    Exhausted,
}

async fn complain(
    host: &impl Host,
    answer: &Result<Response, Fault>,
    tries: i64,
    retry: Retry,
    backoff: &mut Backoff,
) -> Result<(), Fault> {
    let kind = match retry {
        Retry::Allowed => c"ProxyConnectCommandFailedRetryable",
        Retry::Exhausted => c"ProxyConnectCommandFailed",
    };
    let event = Event::new(Severity::Warning, kind)
        .unnamed()
        .repeated(Repetition::OncePerMinute);
    let event = match answer {
        Err(fault) => event.because(*fault),
        Ok(response) => event.detail(c"ResponseCode", i64::from(response.status)),
    };
    let event = event.detail(c"ThisTry", tries);
    match retry {
        Retry::Allowed => {
            let requested = answer
                .as_ref()
                .ok()
                .and_then(|response| Some((response, requested_seconds(&response.headers)?)));
            let event = match requested {
                Some((response, _)) => {
                    event.detail(c"RetryAfterHeader", response.headers.get("Retry-After"))
                }
                None => event,
            };
            let seconds = backoff
                .next(LONGEST_WAIT_SECONDS)
                .max(requested.map_or(0.0, |(_, seconds)| seconds));
            host.report(event.detail(c"RetryDelay", seconds));
            host.pause(seconds, Priority::DEFAULT_DELAY).await
        }
        Retry::Exhausted => {
            host.report(event);
            Err(match answer.as_ref().map(|response| response.status) {
                Ok(406) => NOT_ACCEPTED,
                Ok(401) => UNAUTHORIZED,
                _ => CONNECTION_FAILED,
            })
        }
    }
}
