use std::{
    cell::{Cell, RefCell},
    io::{self, IoSlice, Read, Write},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use bytes::{Buf, BytesMut};
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_reactor::readiness::Direction;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_transport::station::Trust;
use futures::future::{Either, select};
use rustls::Connection;

use crate::{
    link::Line,
    security::{Security, Side},
};

const FAILED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);
const INTAKE: usize = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    Flowing,
    Dry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Clear,
    Blocked,
}

enum Step {
    Write,
    Read,
}

struct Outlet<'a>(&'a Line);

impl Write for Outlet<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_vectored(&[IoSlice::new(bytes)])
    }

    fn write_vectored(&mut self, chunks: &[IoSlice]) -> io::Result<usize> {
        let written = self.0.send(chunks)?;
        written.ok_or_else(|| io::ErrorKind::WouldBlock.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Seal {
    session: Arc<Mutex<Connection>>,
    security: Security,
    side: Side,
    intake: RefCell<BytesMut>,
    supply: Cell<Supply>,
    owed: Cell<usize>,
}

fn digest(session: &mut Connection, records: &mut BytesMut) -> Result<(), rustls::Error> {
    let read = session.read_tls(&mut &records[..]);
    records.advance(read.unwrap_or_default());
    session.process_new_packets().map(drop)
}

impl Seal {
    pub fn new(security: &Security, side: Side, far_end: Address) -> Result<Self, Fault> {
        Ok(Self {
            session: Arc::new(Mutex::new(security.session(side, far_end)?)),
            security: security.clone(),
            side,
            intake: RefCell::default(),
            supply: Cell::new(Supply::Flowing),
            owed: Cell::default(),
        })
    }

    fn session(&self) -> MutexGuard<'_, Connection> {
        self.session.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn trust(&self) -> Trust {
        match self.session().peer_certificates() {
            Some(_) => Trust::Trusted,
            None => Trust::Untrusted,
        }
    }

    pub fn has_supply(&self) -> bool {
        self.supply.get() == Supply::Flowing
    }

    fn flush(&self, line: &Line) -> Result<Way, Fault> {
        let mut session = self.session();
        let mut way = Way::Clear;
        while way == Way::Clear && session.wants_write() {
            way = match session.write_tls(&mut Outlet(line)) {
                Ok(_) => Ok(Way::Clear),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(Way::Blocked),
                Err(_) => Err(FAILED),
            }?;
        }
        Ok(way)
    }

    fn refill(&self, line: &Line) -> Result<Supply, Fault> {
        let mut intake = self.intake.borrow_mut();
        match intake.is_empty() {
            false => Ok(Supply::Flowing),
            true => {
                intake.resize(INTAKE, 0);
                let taken = line.take(&mut intake);
                intake.truncate(*taken.as_ref().unwrap_or(&0));
                taken.map(|taken| match taken {
                    0 => Supply::Dry,
                    _ => Supply::Flowing,
                })
            }
        }
    }

    fn unseal(&self, room: &mut [u8]) -> Result<usize, Fault> {
        match self.session().reader().read(room) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Ok(0) | Err(_) => Err(FAILED),
            Ok(read) => Ok(read),
        }
    }

    fn draw(&self, line: &Line) -> Result<Supply, Fault> {
        let supply = self.refill(line)?;
        if supply == Supply::Flowing {
            let digested = digest(&mut self.session(), &mut self.intake.borrow_mut());
            self.flush(line)?;
            digested.map_err(|_| FAILED)?;
        }
        Ok(supply)
    }

    pub fn read(&self, line: &Line, room: &mut [u8]) -> Result<usize, Fault> {
        let mut filled = 0;
        let mut supply = Ok(Supply::Flowing);
        while filled < room.len() && supply == Ok(Supply::Flowing) {
            supply = match self.unseal(&mut room[filled..]) {
                Ok(0) => self.draw(line),
                Ok(read) => {
                    filled += read;
                    Ok(Supply::Flowing)
                }
                Err(fault) => Err(fault),
            };
        }
        self.supply.set(match supply {
            Ok(supply) => supply,
            Err(_) => Supply::Flowing,
        });
        match filled {
            0 => supply.map(|_| 0),
            filled => Ok(filled),
        }
    }

    pub fn write(&self, line: &Line, chunks: &[IoSlice]) -> Result<usize, Fault> {
        if self.owed.get() == 0 {
            let accepted = self.session().writer().write_vectored(chunks);
            self.owed.set(accepted.map_err(|_| FAILED)?);
        }
        Ok(match self.flush(line)? {
            Way::Clear => self.owed.take(),
            Way::Blocked => 0,
        })
    }

    pub fn close(&self, line: &Line) {
        self.session().send_close_notify();
        self.flush(line).map(drop).unwrap_or_default();
    }

    fn step(&self, line: &Line) -> Result<Option<Step>, Fault> {
        let way = self.flush(line)?;
        Ok(match (way, self.session().is_handshaking()) {
            (Way::Blocked, _) => Some(Step::Write),
            (Way::Clear, true) => Some(Step::Read),
            (Way::Clear, false) => None,
        })
    }

    async fn learn(&self, line: &Line, far_end: Address) -> Result<(), Fault> {
        if self.refill(line)? == Supply::Flowing {
            let (session, mut records) = (self.session.clone(), self.intake.take());
            let study = move || {
                let mut session = session.lock().unwrap_or_else(PoisonError::into_inner);
                let mut outcome = Ok(());
                while outcome.is_ok() && !records.is_empty() && session.is_handshaking() {
                    outcome = digest(&mut session, &mut records);
                }
                outcome.map(|()| records)
            };
            let studied = match self.security.helpers(self.side) {
                Some(helpers) => helpers.run(Priority::HANDSHAKE, study).await?,
                None => study(),
            };
            match studied {
                Ok(left) => drop(self.intake.replace(left)),
                Err(error) => {
                    self.security.complain(self.side, far_end, &error);
                    self.flush(line)?;
                    Err(FAILED)?;
                }
            }
        }
        Ok(())
    }

    async fn greet(&self, line: &Line, far_end: Address) -> Result<(), Fault> {
        while let Some(step) = self.step(line)? {
            match step {
                Step::Write => line.wait(Direction::Outward).await?,
                Step::Read => {
                    line.wait(Direction::Inward).await?;
                    self.learn(line, far_end).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn shake_hands(&self, line: &Line, far_end: Address) -> Result<(), Fault> {
        let (security, side) = (&self.security, self.side);
        if side == Side::Host {
            security.admit(side, far_end).await?;
        }
        let permit = security.permit().await?;
        let reactor = security.reactor();
        let patience = reactor.pause(security.patience(), Priority::DEFAULT_DELAY);
        let greeting = std::pin::pin!(self.greet(line, far_end));
        let met = match select(greeting, patience).await {
            Either::Left((met, _)) => met,
            Either::Right(_) => Err(FAILED),
        };
        if met.is_err_and(|fault| fault.code != ErrorCode::OPERATION_CANCELLED) {
            security.strike(side, far_end);
        }
        drop(permit);
        met?;
        reactor.pause(0.0, Priority::HANDSHAKE).await
    }
}
