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
    seal::Seal,
    security::{Security, Side},
    socket::{Standing, address, socket},
};

const FAILED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);

pub type Volume = Rc<Cell<i64>>;

pub struct Line {
    stream: RefCell<TcpStream>,
    registration: Registration,
}

impl Drop for Line {
    fn drop(&mut self) {
        let stream = self.stream.get_mut();
        self.registration.cancel(stream).unwrap_or_default();
    }
}

impl Line {
    fn over(reactor: &Reactor, mut stream: TcpStream) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        Ok(Self {
            registration: reactor.register(&mut stream)?,
            stream: RefCell::new(stream),
        })
    }

    pub fn wait(&self, direction: Direction) -> Operation<()> {
        self.registration.readiness.wait(direction)
    }

    pub fn send(&self, chunks: &[IoSlice]) -> io::Result<Option<usize>> {
        let written = self.stream.borrow_mut().write_vectored(chunks);
        let readiness = &self.registration.readiness;
        readiness.attempt(Direction::Outward, written)
    }

    pub fn take(&self, room: &mut [u8]) -> Result<usize, Fault> {
        let read = self.stream.borrow_mut().read(room);
        let readiness = &self.registration.readiness;
        match readiness.attempt(Direction::Inward, read) {
            Ok(Some(0)) | Err(_) => Err(FAILED),
            Ok(read) => Ok(read.unwrap_or_default()),
        }
    }

    async fn connected(&self) -> Result<(), Fault> {
        self.wait(Direction::Outward).await?;
        let problem = self.stream.borrow().take_error().map_err(failed)?;
        problem.map_or(Ok(()), |problem| Err(failed(problem)))?;
        self.stream.borrow().peer_addr().map(drop).map_err(failed)
    }

    fn close(&self) {
        let stream = self.stream.borrow();
        stream.shutdown(Shutdown::Both).unwrap_or_default();
        self.registration.readiness.abandon(FAILED);
    }
}

enum Cover {
    Open,
    Sealed(Seal),
}

impl Cover {
    fn new(security: &Security, side: Side, far_end: Address) -> Result<Self, Fault> {
        match far_end.is_encrypted() {
            true => Seal::new(security, side, far_end).map(Self::Sealed),
            false => Ok(Self::Open),
        }
    }
}

#[derive(Clone)]
pub struct Exchange {
    pub reactor: Reactor,
    pub security: Security,
    pub received: Volume,
}

struct Wire {
    line: Rc<Line>,
    cover: Cover,
    received: Volume,
    id: LinkId,
    far_end: Address,
}

#[derive(Clone)]
pub struct TcpLink(Rc<Wire>);

fn failed(_: io::Error) -> Fault {
    FAILED
}

impl TcpLink {
    fn over(
        exchange: &Exchange,
        stream: TcpStream,
        side: Side,
        far_end: Address,
    ) -> Result<Self, Fault> {
        let line = Line::over(&exchange.reactor, stream).map_err(failed)?;
        Self::along(exchange, Rc::new(line), side, far_end)
    }

    fn along(
        exchange: &Exchange,
        line: Rc<Line>,
        side: Side,
        far_end: Address,
    ) -> Result<Self, Fault> {
        Ok(Self(Rc::new(Wire {
            cover: Cover::new(&exchange.security, side, far_end)?,
            received: exchange.received.clone(),
            id: [fastrand::u64(..), fastrand::u64(..)],
            far_end,
            line,
        })))
    }

    pub fn towards(&self, exchange: &Exchange, far_end: Address) -> Result<Self, Fault> {
        Self::along(exchange, self.0.line.clone(), Side::Caller, far_end)
    }

    pub async fn dial(exchange: Exchange, far_end: Address) -> Result<Self, Fault> {
        if far_end.is_encrypted() {
            exchange.security.admit(Side::Caller, far_end).await?;
        }
        let stream = TcpStream::connect(socket(far_end)).map_err(failed)?;
        let link = Self::over(&exchange, stream, Side::Caller, far_end)?;
        link.0.line.connected().await?;
        Ok(link)
    }

    pub fn write(&self, chunks: &[IoSlice]) -> Result<usize, Fault> {
        let Wire { line, cover, .. } = &*self.0;
        match cover {
            Cover::Open => line
                .send(chunks)
                .map(Option::unwrap_or_default)
                .map_err(failed),
            Cover::Sealed(seal) => seal.write(line, chunks),
        }
    }

    pub fn take(&self, room: &mut [u8]) -> Result<usize, Fault> {
        let Wire { line, cover, .. } = &*self.0;
        match cover {
            Cover::Open => line.take(room),
            Cover::Sealed(seal) => seal.read(line, room),
        }
    }

    fn shake_hands(&self) -> Operation<()> {
        let link = self.0.clone();
        match link.cover {
            Cover::Open => ready(Ok(())).boxed_local(),
            Cover::Sealed(_) => async move {
                match &link.cover {
                    Cover::Open => Ok(()),
                    Cover::Sealed(seal) => seal.shake_hands(&link.line, link.far_end).await,
                }
            }
            .boxed_local(),
        }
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
        match &self.0.cover {
            Cover::Open => Trust::Trusted,
            Cover::Sealed(seal) => seal.trust(),
        }
    }

    fn accept_handshake(&self) -> Operation<()> {
        self.shake_hands()
    }

    fn connect_handshake(&self) -> Operation<()> {
        self.shake_hands()
    }

    fn readable(&self) -> Operation<()> {
        match &self.0.cover {
            Cover::Sealed(seal) if seal.has_supply() => ready(Ok(())).boxed_local(),
            Cover::Open | Cover::Sealed(_) => self.0.line.wait(Direction::Inward),
        }
    }

    fn writable(&self) -> Operation<()> {
        self.0.line.wait(Direction::Outward)
    }

    fn read(&self, block: &NativeBlock, place: Range<usize>) -> Result<usize, Fault> {
        let mut outcome = Ok(0);
        block.write(place, |room| {
            outcome = self.take(room);
            outcome.unwrap_or_default()
        });
        let received = &self.0.received;
        received.set(received.get() + outcome.unwrap_or_default() as i64);
        outcome
    }

    fn is_corruptible(&self) -> bool {
        false
    }

    fn note_corruption(&self) {}

    fn close(&self) {
        let Wire { line, cover, .. } = &*self.0;
        if let Cover::Sealed(seal) = cover {
            seal.close(line);
        }
        line.close();
    }
}

pub struct TcpEntrance {
    listener: Rc<RefCell<TcpListener>>,
    registration: Rc<Registration>,
    exchange: Exchange,
    address: Address,
}

impl TcpEntrance {
    pub fn open(exchange: Exchange, place: Address) -> io::Result<Self> {
        let mut listener = TcpListener::bind(socket(place))?;
        let registration = Rc::new(exchange.reactor.register(&mut listener)?);
        let address = address(listener.local_addr()?, Standing::Public, place);
        Ok(Self {
            listener: Rc::new(RefCell::new(listener)),
            registration,
            exchange,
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
        let (exchange, own) = (self.exchange.clone(), self.address);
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
                TcpLink::over(&exchange, stream, Side::Host, far_end)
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
