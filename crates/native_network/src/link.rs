use std::{
    cell::{Cell, RefCell},
    io::{self, IoSlice, Read, Write},
    net::Shutdown,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_reactor::{
    reactor::{Reactor, Registration},
    readiness::Direction,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_transport::station::{Link, LinkId, Listener, Trust};
use futures::{FutureExt, future::ready};
use mio::net::{TcpListener, TcpStream};

use crate::{
    block::NativeBlock,
    socket::{Standing, address, socket},
};

const FAILED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);

pub type Volume = Rc<Cell<i64>>;

struct Wire {
    stream: RefCell<TcpStream>,
    received: Volume,
    registration: Registration,
    id: LinkId,
    far_end: Address,
}

impl Drop for Wire {
    fn drop(&mut self) {
        let stream = self.stream.get_mut();
        self.registration.cancel(stream).unwrap_or_default();
    }
}

#[derive(Clone)]
pub struct TcpLink(Rc<Wire>);

fn failed(_: io::Error) -> Fault {
    FAILED
}

impl TcpLink {
    fn over(
        reactor: &Reactor,
        mut stream: TcpStream,
        far_end: Address,
        received: Volume,
    ) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        Ok(Self(Rc::new(Wire {
            registration: reactor.register(&mut stream)?,
            stream: RefCell::new(stream),
            received,
            id: [fastrand::u64(..), fastrand::u64(..)],
            far_end,
        })))
    }

    pub async fn dial(reactor: Reactor, far_end: Address, received: Volume) -> Result<Self, Fault> {
        let stream = TcpStream::connect(socket(far_end)).map_err(failed)?;
        let link = Self::over(&reactor, stream, far_end, received).map_err(failed)?;
        link.writable().await?;
        let problem = link.0.stream.borrow().take_error().map_err(failed)?;
        problem.map_or(Ok(()), |problem| Err(failed(problem)))?;
        link.0.stream.borrow().peer_addr().map_err(failed)?;
        Ok(link)
    }

    pub fn write(&self, chunks: &[IoSlice]) -> Result<usize, Fault> {
        let written = self.0.stream.borrow_mut().write_vectored(chunks);
        let readiness = &self.0.registration.readiness;
        let written = readiness.attempt(Direction::Outward, written);
        written.map(Option::unwrap_or_default).map_err(failed)
    }
}

impl Link for TcpLink {
    type Block = NativeBlock;

    fn id(&self) -> LinkId {
        self.0.id
    }

    fn far_end(&self) -> Address {
        self.0.far_end
    }

    fn trust(&self) -> Trust {
        Trust::Trusted
    }

    fn accept_handshake(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn connect_handshake(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn readable(&self) -> Operation<()> {
        self.0.registration.readiness.wait(Direction::Inward)
    }

    fn writable(&self) -> Operation<()> {
        self.0.registration.readiness.wait(Direction::Outward)
    }

    fn read(&self, block: &NativeBlock, place: Range<usize>) -> Result<usize, Fault> {
        let mut outcome = Ok(0);
        block.write(place, |room| {
            outcome = self.0.stream.borrow_mut().read(room);
            outcome.as_ref().map_or(0, |read| *read)
        });
        let readiness = &self.0.registration.readiness;
        match readiness.attempt(Direction::Inward, outcome) {
            Ok(Some(0)) | Err(_) => Err(FAILED),
            Ok(Some(read)) => {
                let received = &self.0.received;
                received.set(received.get() + read as i64);
                Ok(read)
            }
            Ok(None) => Ok(0),
        }
    }

    fn is_corruptible(&self) -> bool {
        false
    }

    fn note_corruption(&self) {}

    fn close(&self) {
        let stream = self.0.stream.borrow();
        stream.shutdown(Shutdown::Both).unwrap_or_default();
        self.0.registration.readiness.abandon(FAILED);
    }
}

pub struct TcpEntrance {
    listener: Rc<RefCell<TcpListener>>,
    registration: Rc<Registration>,
    reactor: Reactor,
    address: Address,
    received: Volume,
}

impl TcpEntrance {
    pub fn open(reactor: &Reactor, place: Address, received: Volume) -> io::Result<Self> {
        let mut listener = TcpListener::bind(socket(place))?;
        let registration = Rc::new(reactor.register(&mut listener)?);
        let address = address(listener.local_addr()?, Standing::Public, place);
        Ok(Self {
            listener: Rc::new(RefCell::new(listener)),
            registration,
            reactor: reactor.clone(),
            received,
            address,
        })
    }
}

impl Listener for TcpEntrance {
    type Link = TcpLink;

    fn address(&self) -> Address {
        self.address
    }

    fn accept(&self) -> Operation<Option<TcpLink>> {
        let (listener, registration) = (self.listener.clone(), self.registration.clone());
        let (reactor, own) = (self.reactor.clone(), self.address);
        let received = self.received.clone();
        async move {
            let mut visitor = None;
            while visitor.is_none() {
                registration.readiness.wait(Direction::Inward).await?;
                let accepted = listener.borrow().accept();
                let accepted = registration
                    .readiness
                    .attempt(Direction::Inward, accepted)
                    .map_err(failed)?;
                visitor = accepted;
            }
            let link = visitor.map(|(stream, place)| {
                let far_end = address(place, Standing::Private, own);
                TcpLink::over(&reactor, stream, far_end, received)
            });
            Ok(link.and_then(Result::ok))
        }
        .boxed_local()
    }
}

impl Drop for TcpEntrance {
    fn drop(&mut self) {
        let listener = &mut *self.listener.borrow_mut();
        self.registration.cancel(listener).unwrap_or_default();
    }
}
