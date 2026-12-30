use std::{
    cell::RefCell,
    net::{SocketAddr, ToSocketAddrs},
    rc::Rc,
};

use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
    hostname::Hostname,
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    reply::{ReplyPromise, Request},
    uid::Uid,
};

use crate::{
    cluster::Coordinator,
    service::{Place, Remote},
    socket::named,
    station::{Native, NativeNetwork},
};

const LOST: Fault = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);
const UNKNOWN_NAME: Fault = Fault::genuine(ErrorCode::LOOKUP_FAILED);

fn found(name: Hostname) -> Vec<Address> {
    let port = name.service.parse::<u16>().ok();
    let sockets = port.and_then(|port| (name.host.as_str(), port).to_socket_addrs().ok());
    let is_usable = |socket: &SocketAddr| socket.is_ipv4() || !socket.ip().is_loopback();
    let sockets = sockets.into_iter().flatten().filter(is_usable);
    sockets
        .map(|socket| named(socket, name.protection))
        .collect()
}

pub async fn addresses(host: &Native, name: &Hostname) -> Result<Vec<Address>, Fault> {
    let (name, clerk) = (name.clone(), host.clerk()?);
    let search = clerk.run(Priority::DEFAULT_ENDPOINT, move || found(name));
    search.await
}

pub async fn resolve(network: &NativeNetwork, name: &Hostname) -> Result<Address, Fault> {
    let host = network.station();
    let found = addresses(host, name).await?;
    match found.len() {
        0 => Err(UNKNOWN_NAME),
        count => Ok(found[host.between(0..count as i64) as usize]),
    }
}

pub struct Seat<Q> {
    network: NativeNetwork,
    coordinator: Coordinator,
    token: u64,
    remote: RefCell<Option<Rc<Remote<Q>>>>,
}

impl<Q: Request> Seat<Q>
where
    Q::Reply: Clone + 'static,
{
    pub fn at(network: &NativeNetwork, coordinator: &Coordinator, token: u64) -> Self {
        Self {
            network: network.clone(),
            coordinator: coordinator.clone(),
            token,
            remote: RefCell::default(),
        }
    }

    async fn remote(&self) -> Result<Rc<Remote<Q>>, Fault> {
        let address = match &self.coordinator {
            Coordinator::Address(address) => *address,
            Coordinator::Name(name) => resolve(&self.network, name).await?,
        };
        let place = Place {
            contact: Contact {
                primary: address,
                secondary: None,
            },
            token: Uid::well_known(self.token),
        };
        let known = self.remote.take().filter(|remote| remote.place() == place);
        let remote = known.unwrap_or_else(|| Rc::new(Remote::at(&self.network, place)));
        self.remote.replace(Some(remote.clone()));
        Ok(remote)
    }

    pub async fn attempt(
        &self,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault> {
        self.remote().await?.attempt(request).await
    }

    pub async fn insist(
        &self,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault> {
        let rules = self.network.station().rules().names;
        let mut pause = rules.first_pause;
        let mut answer = self.attempt(&request).await;
        while matches!(answer, Err(LOST | UNKNOWN_NAME)) {
            let host = self.network.station();
            host.pause(pause, Priority::DEFAULT_DELAY).await?;
            pause = rules.longest_pause.min(pause * 2.0);
            answer = self.attempt(&request).await;
        }
        answer
    }
}
