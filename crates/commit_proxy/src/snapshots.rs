use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    proxy::{Proxy, Recovery},
    queries::Question,
    system::LOG_ANTI_QUORUM,
    uid::Uid,
    whitelist::Permission,
    world::StateStore,
};

pub trait SnapQuery: Question {
    fn payload(&self) -> Bytes;
    fn id(&self) -> Uid;
    fn done(self);
}

pub trait SnapDesk: Proxy {
    fn distribute_snapshot(&self, payload: &[u8], id: Uid) -> Option<Operation<()>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Working,
    Asking { retry: i32 },
    Over,
}

struct Journal<H: Host> {
    host: H,
    payload: Bytes,
    id: Uid,
    phase: Phase,
}

impl<H: Host> Journal<H> {
    fn event(&self, event: Event) -> Event {
        event
            .by(Reporter::Nobody)
            .detail(c"SnapPayload", &self.payload)
            .detail(c"SnapUID", self.id.abbreviated())
    }

    fn enter(&self, event: Event) {
        self.host.report(self.event(event));
    }

    fn unanswered(&self, fault: Fault, retry: i32) {
        let kind = c"SnapCommitProxy_DDSnapResponseError";
        let event = self.event(Event::info(kind).because(fault));
        self.host.report(event.detail(c"Retry", i64::from(retry)));
    }

    fn failed(&self, fault: Fault) {
        self.enter(Event::info(c"SnapCommitProxy_SnapReqError").because(fault));
    }

    fn close(&mut self) {
        self.phase = Phase::Over;
    }

    fn refusal(&self, kind: &'static std::ffi::CStr, code: ErrorCode) -> Fault {
        self.enter(Event::info(kind));
        Fault::genuine(code)
    }
}

impl<H: Host> Drop for Journal<H> {
    fn drop(&mut self) {
        match self.phase {
            Phase::Over => {}
            Phase::Working => self.failed(Fault::CANCELLED),
            Phase::Asking { retry } => {
                self.unanswered(Fault::CANCELLED, retry);
                self.failed(Fault::CANCELLED);
            }
        }
    }
}

fn leading_number(text: &[u8]) -> i64 {
    let text = text.trim_ascii_start();
    let (sign, digits) = match text {
        [b'-', digits @ ..] => (-1, digits),
        [b'+', digits @ ..] => (1, digits),
        digits => (1, digits),
    };
    let magnitude = digits
        .iter()
        .take_while(|digit| digit.is_ascii_digit())
        .fold(0_i64, |number, digit| {
            number
                .saturating_mul(10)
                .saturating_add(i64::from(digit - b'0'))
        });
    sign * magnitude
}

fn check<P: SnapDesk>(proxy: &P, journal: &Journal<P::Host>) -> Result<(), Fault> {
    let path = journal.payload.split(|byte| *byte == b' ').next();
    let whitelist = &proxy.books().whitelist;
    match whitelist.permission(proxy.host(), path.unwrap_or_default()) {
        Permission::Granted => Ok(()),
        Permission::Denied => Err(journal.refusal(
            c"SnapCommitProxy_WhiteListCheckFailed",
            ErrorCode::SNAP_PATH_NOT_WHITELISTED,
        )),
    }?;
    match proxy.recovery() {
        Recovery::FULLY_RECOVERED => Ok(()),
        _ => Err(journal.refusal(
            c"SnapCommitProxy_ClusterNotFullyRecovered",
            ErrorCode::SNAP_NOT_FULLY_RECOVERED_UNSUPPORTED,
        )),
    }?;
    let quorum = proxy.store().get(LOG_ANTI_QUORUM);
    match quorum.map_or(0, |quorum| leading_number(&quorum)) {
        1.. => Err(journal.refusal(
            c"SnapCommitProxy_LogAntiQuorumNotSupported",
            ErrorCode::SNAP_LOG_ANTI_QUORUM_UNSUPPORTED,
        )),
        _ => Ok(()),
    }
}

async fn distribute<P: SnapDesk>(proxy: &P, journal: &mut Journal<P::Host>) -> Result<(), Fault> {
    check(proxy, journal)?;
    let host = proxy.host();
    let tuning = proxy.tuning();
    let mut backoff = tuning.snapshot_backoff;
    let mut retry = 0;
    let mut answer = ask(proxy, journal, retry).await?;
    while let Err(fault) = answer {
        journal.phase = Phase::Working;
        journal.unanswered(fault, retry);
        retry += 1;
        Some(())
            .filter(|()| fault.code == ErrorCode::REQUEST_MAYBE_DELIVERED)
            .filter(|()| retry <= tuning.snapshot_retries)
            .ok_or(fault)?;
        host.pause(backoff, Priority::DEFAULT_DELAY).await?;
        backoff *= 2.0;
        answer = ask(proxy, journal, retry).await?;
    }
    journal.phase = Phase::Working;
    Ok(())
}

async fn ask<P: SnapDesk>(
    proxy: &P,
    journal: &mut Journal<P::Host>,
    retry: i32,
) -> Result<Result<(), Fault>, Fault> {
    match proxy.distribute_snapshot(&journal.payload, journal.id) {
        None => {
            proxy.host().report(
                Event::new(Severity::Alarm, c"DataDistributorNotPresent")
                    .by(Reporter::Nobody)
                    .detail(c"Operation", "SnapRequest"),
            );
            Err(Fault::genuine(ErrorCode::DD_NOT_FOUND))
        }
        Some(asked) => {
            journal.phase = Phase::Asking { retry };
            Ok(asserting(asked).await)
        }
    }
}

pub async fn take_snapshot<P: SnapDesk, Q: SnapQuery>(proxy: P, query: Q) -> Result<(), Fault> {
    let mut journal = Journal {
        host: proxy.host().clone(),
        payload: query.payload(),
        id: query.id(),
        phase: Phase::Working,
    };
    journal.enter(Event::info(c"SnapCommitProxy_SnapReqEnter"));
    let taken = asserting(distribute(&proxy, &mut journal)).await;
    journal.close();
    match taken {
        Ok(()) => query.done(),
        Err(fault) => {
            journal.failed(fault);
            Some(())
                .filter(|()| fault.code != ErrorCode::OPERATION_CANCELLED)
                .ok_or(fault)?;
            query.refuse(fault);
        }
    }
    journal.enter(Event::info(c"SnapCommitProxy_SnapReqExit"));
    Ok(())
}
