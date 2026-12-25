use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Repetition, Reporter, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};

use crate::proxy::{Meter, Pace, Proxy, Tuning};

pub trait Question: 'static {
    fn refuse(self, fault: Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Upwards,
    Downwards,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wish {
    pub tenant: Option<i64>,
    pub since: Option<Version>,
    pub begin: Bytes,
    pub end: Option<Bytes>,
    pub limit: i32,
    pub direction: Direction,
}

#[derive(Clone, Copy)]
pub enum Trouble {
    InSimulation,
    WhileUnhurried,
}

impl Trouble {
    fn is_due<P: Proxy>(self, proxy: &P) -> bool {
        match self {
            Self::InSimulation => proxy.host().setting() == Setting::Simulated,
            Self::WhileUnhurried => proxy.pace() == Pace::Unhurried,
        }
    }
}

pub struct Rules {
    pub asked: Meter,
    pub answered: Meter,
    pub refused: Meter,
    pub trouble: Trouble,
    pub line: u32,
    pub probability: f64,
    pub overflow: &'static std::ffi::CStr,
    pub reporter: Reporter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    Usual,
    Vital,
}

pub trait Service<P: Proxy>: 'static {
    type Question: Question;

    const RULES: Rules;

    fn capacity(tuning: &Tuning) -> i64;
    fn next(proxy: &P) -> Operation<Self::Question>;
    fn answer(proxy: P, question: Self::Question) -> Operation<()>;

    fn priority(_question: &Self::Question, _tuning: &Tuning) -> Priority {
        Priority::Usual
    }
}

fn is_overwhelmed<P: Proxy>(proxy: &P, rules: &Rules, capacity: i64) -> bool {
    let site = Site {
        component: "CommitProxyServer",
        number: rules.line,
    };
    let waiting = proxy.total(rules.asked) - proxy.total(rules.answered);
    waiting > capacity
        || rules.trouble.is_due(proxy)
            && proxy
                .host()
                .misbehaves(site, Odds::Chance(rules.probability))
}

pub async fn serve<P: Proxy, S: Service<P>>(proxy: P) -> Result<(), Fault> {
    loop {
        let question = S::next(&proxy).await?;
        let (rules, tuning) = (&S::RULES, proxy.tuning());
        let is_usual = S::priority(&question, &tuning) == Priority::Usual;
        match is_usual && is_overwhelmed(&proxy, rules, S::capacity(&tuning)) {
            true => {
                proxy.count(rules.refused);
                question.refuse(Fault::genuine(
                    ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED,
                ));
                proxy.host().report(
                    Event::new(Severity::Alarm, rules.overflow)
                        .by(rules.reporter)
                        .repeated(Repetition::OncePerMinute),
                );
            }
            false => {
                proxy.count(rules.asked);
                proxy.adopt(S::answer(proxy.clone(), question));
            }
        }
    }
}
