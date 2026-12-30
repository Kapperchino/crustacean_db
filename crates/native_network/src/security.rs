use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::{Rc, Weak},
    thread::available_parallelism,
    time::SystemTime,
};

use crustacean_core::{
    address::{Address, Ip},
    error::ErrorCode,
};
use crustacean_reactor::{offload::Offload, reactor::Reactor};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    permits::{Permit, Permits},
    priority::Priority,
    shared::Shared,
};
use crustacean_tls::{
    context::Context,
    settings::{Part, Settings},
    verifier::Refusal,
};
use rustls::Connection;

use crate::{
    rules::{HandshakeRules, SecurityRules},
    socket::socket,
};

const FAILED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);
const TLS_ERROR: Fault = Fault::genuine(ErrorCode::TLS_ERROR);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Side {
    Caller,
    Host,
}

impl Side {
    fn suspect(self, far_end: Address) -> Suspect {
        Suspect {
            ip: far_end.ip,
            port: match self {
                Self::Caller => far_end.port,
                Self::Host => 0,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Suspect {
    ip: Ip,
    port: u16,
}

#[derive(Clone, Copy, Debug)]
struct Strikes {
    count: i64,
    until: f64,
}

struct Office {
    reactor: Reactor,
    rules: SecurityRules,
    settings: Settings,
    context: RefCell<Option<Context>>,
    helpers: RefCell<BTreeMap<Side, Offload>>,
    permits: Rc<Permits<Reactor>>,
    strikes: RefCell<BTreeMap<Suspect, Strikes>>,
    refusals: Cell<i64>,
    upkeep: RefCell<Option<Shared<()>>>,
}

#[derive(Clone)]
pub struct Security(Rc<Office>);

type Ages = [Option<SystemTime>; 3];

impl Security {
    pub fn new(reactor: &Reactor, rules: SecurityRules, settings: Settings) -> Self {
        let security = Self(Rc::new(Office {
            permits: Permits::new(reactor.clone(), rules.handshakes),
            reactor: reactor.clone(),
            rules,
            settings,
            context: RefCell::default(),
            helpers: RefCell::default(),
            strikes: RefCell::default(),
            refusals: Cell::default(),
            upkeep: RefCell::default(),
        }));
        security.report_settings();
        match security.renewed() {
            Ok(context) => drop(security.0.context.replace(Some(context))),
            Err(fault) => security.report(Event::info(c"Net2TLSInitError").because(fault)),
        }
        let upkeep = Shared::launch(Self::stay_fresh(Rc::downgrade(&security.0)));
        security.0.upkeep.replace(Some(upkeep));
        security
    }

    fn report(&self, event: Event) {
        self.0.reactor.report(event);
    }

    fn report_settings(&self) {
        let path = |part| {
            let path = self.0.settings.path(part).unwrap_or_default();
            path.display().to_string()
        };
        self.report(
            Event::info(c"Net2TLSConfig")
                .detail(c"CAPath", path(Part::Authorities))
                .detail(c"CertificatePath", path(Part::Certificate))
                .detail(c"KeyPath", path(Part::Key)),
        );
    }

    fn renewed(&self) -> Result<Context, Fault> {
        let loaded = self.0.settings.load().map_err(|unreadable| {
            eprintln!("Warning: {unreadable}");
            Fault::genuine(unreadable.code)
        })?;
        Context::of(&loaded).map_err(|unusable| {
            let event = Event::info(c"TLSContextConfigureError");
            self.report(event.detail(c"What", unusable.to_string()));
            TLS_ERROR
        })
    }

    async fn stay_fresh(office: Weak<Office>) -> Result<(), Fault> {
        let mut known = Ages::default();
        let mut mismatches = 0_i64;
        if let Some(office) = office.upgrade() {
            known = Self(office).ages();
        }
        let resting = |office: Rc<Office>| Self(office).rest();
        while let Some(rest) = office.upgrade().and_then(resting) {
            rest.await?;
            if let Some(security) = office.upgrade().map(Self) {
                let ages = security.ages();
                let mut pairs = ages.iter().zip(&known);
                let is_changed = pairs.any(|(age, known)| age.is_some() && age != known);
                known = ages;
                if is_changed {
                    mismatches = security.refresh(mismatches);
                }
            }
        }
        Ok(())
    }

    fn rest(&self) -> Option<Operation<()>> {
        let seconds = self.0.settings.refresh.as_secs_f64();
        let pause = self.0.reactor.pause(seconds, Priority::DEFAULT_DELAY);
        Some(pause).filter(|_| seconds > 0.0)
    }

    fn ages(&self) -> Ages {
        Part::ALL.map(|part| {
            let written = self.0.settings.written_at(part)?;
            let kind = match part {
                Part::Certificate => c"TLSCertificateRefreshStatError",
                Part::Key => c"TLSKeyRefreshStatError",
                Part::Authorities => c"TLSCARefreshStatError",
            };
            written
                .map_err(|path| {
                    let event = Event::new(Severity::Alarm, kind);
                    self.report(event.detail(c"File", path.display().to_string()));
                })
                .ok()
        })
    }

    fn refresh(&self, mismatches: i64) -> i64 {
        self.report(Event::info(c"TLSCertificateRefreshBegin"));
        match self.renewed() {
            Ok(context) => {
                self.0.context.replace(Some(context));
                self.report(Event::info(c"TLSCertificateRefreshSucceeded"));
                0
            }
            Err(fault) => {
                let event = Event::new(Severity::Warning, c"TLSCertificateRefreshMismatch");
                let event = event.because(fault);
                self.report(event.detail(c"mismatches", mismatches + 1));
                mismatches + 1
            }
        }
    }

    pub fn is_ready(&self) -> bool {
        self.0.context.borrow().is_some()
    }

    pub fn refusals(&self) -> i64 {
        self.0.refusals.get()
    }

    pub fn reactor(&self) -> &Reactor {
        &self.0.reactor
    }

    pub fn session(&self, side: Side, far_end: Address) -> Result<Connection, Fault> {
        let context = self.0.context.borrow();
        let context = context.as_ref().ok_or(FAILED)?;
        let session = match side {
            Side::Caller => context.calling(socket(far_end).ip()),
            Side::Host => context.answering(),
        };
        session.map_err(|_| FAILED)
    }

    pub fn helpers(&self, side: Side) -> Option<Offload> {
        let most = self.rules(side).helpers;
        let hire = || {
            let count = available_parallelism().map_or(1, usize::from);
            let hired = Offload::with_threads(count.min(most), self.0.reactor.bell()).ok()?;
            let mut helpers = self.0.helpers.borrow_mut();
            helpers.insert(side, hired.clone());
            Some(hired)
        };
        let known = self.0.helpers.borrow().get(&side).cloned();
        (most > 0).then(|| known.or_else(hire)).flatten()
    }

    fn rules(&self, side: Side) -> &HandshakeRules {
        match side {
            Side::Caller => &self.0.rules.calling,
            Side::Host => &self.0.rules.answering,
        }
    }

    pub fn patience(&self) -> f64 {
        self.0.rules.patience
    }

    pub async fn permit(&self) -> Result<Permit<Reactor>, Fault> {
        let permits = self.0.permits.clone();
        permits.take(1, Priority::DEFAULT_YIELD).await
    }

    pub async fn admit(&self, side: Side, far_end: Address) -> Result<(), Fault> {
        let (suspect, now) = (side.suspect(far_end), self.0.reactor.now());
        let mut strikes = self.0.strikes.borrow_mut();
        strikes.retain(|_, strikes| now < strikes.until);
        let count = strikes.get(&suspect).map_or(0, |strikes| strikes.count);
        drop(strikes);
        match count >= self.rules(side).strikes {
            false => Ok(()),
            true => {
                let event = match side {
                    Side::Caller => Event::info(c"TLSOutgoingConnectionThrottlingWarning"),
                    Side::Host => Event::info(c"TLSIncomingConnectionThrottlingWarning"),
                };
                let text = match side {
                    Side::Caller => far_end.to_string(),
                    Side::Host => far_end.ip.to_string(),
                };
                self.report(event.once_per_second().detail(c"PeerIP", text));
                let reactor = &self.0.reactor;
                reactor
                    .pause(self.patience(), Priority::DEFAULT_DELAY)
                    .await?;
                Err(FAILED)
            }
        }
    }

    pub fn strike(&self, side: Side, far_end: Address) {
        let until = self.0.reactor.now() + self.rules(side).memory;
        let mut strikes = self.0.strikes.borrow_mut();
        strikes
            .entry(side.suspect(far_end))
            .and_modify(|strikes| strikes.count += 1)
            .or_insert(Strikes { count: 0, until });
    }

    pub fn complain(&self, side: Side, far_end: Address, error: &rustls::Error) {
        if let Some(refusal) = Refusal::within(error) {
            self.0.refusals.set(self.0.refusals.get() + 1);
            refusal.reasons().into_iter().for_each(|reason| {
                let event = Event::new(Severity::Warning, c"TLSPolicyFailure");
                let event = event.once_per_second().detail(c"Reason", reason);
                self.report(match refusal {
                    Refusal::Untrusted(problem) => event.detail(c"VerifyError", problem.clone()),
                    Refusal::Mismatched(_) => event,
                });
            });
        }
        let kind = match side {
            Side::Caller => c"N2_ConnectHandshakeError",
            Side::Host => c"N2_AcceptHandshakeError",
        };
        self.report(
            Event::new(Severity::Warning, kind)
                .once_per_second()
                .detail(c"PeerAddr", far_end.to_string())
                .detail(c"PeerAddress", far_end.to_string())
                .detail(c"ErrorMsg", error.to_string()),
        );
    }
}
