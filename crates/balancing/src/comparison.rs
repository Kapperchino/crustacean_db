use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    last_first::settled,
    priority::Priority,
};
use futures::{
    future::{Either, select},
    try_join,
};

use crate::{
    rules::Rules,
    team::{Answer, Trouble},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Agreement {
    Different,
    Same,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Side {
    Primary,
    Twin,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Ballot {
    pub errors: i32,
    pub for_primary: i32,
    pub for_twin: i32,
    pub for_neither: i32,
}

pub trait Examination: Host {
    type Answer: Answer;

    fn hear(&self, side: Side) -> Operation<Self::Answer>;
    fn twin_id(&self) -> String;
    fn count_request(&self);
    fn count_timeout(&self);
    fn blame(&self, side: Side, fault: Fault);
    fn record_latency(&self, primary: f64, twin: f64);
    fn compare(&self, first: &Self::Answer, second: &Self::Answer) -> Agreement;
    fn team_size(&self) -> usize;
    fn ask_others(&self) -> Vec<Operation<Self::Answer>>;
    fn note_mismatch(&self);
    fn note_ballot(&self, ballot: Ballot);
    fn report_mismatch(&self, primary: &Self::Answer, twin: &Self::Answer);
}

struct Heard<A> {
    answer: A,
    at: f64,
}

struct Pair<A> {
    primary: Heard<A>,
    twin: Heard<Option<A>>,
}

async fn heard<A>(
    host: &impl Host,
    answer: impl Future<Output = Result<A, Fault>>,
) -> Result<Heard<A>, Fault> {
    let answer = answer.await?;
    Ok(Heard {
        answer,
        at: host.now(),
    })
}

async fn hear_both<E: Examination>(exam: &E, timeout: f64) -> Result<Pair<E::Answer>, Fault> {
    let late = exam.pause(timeout, Priority::DEFAULT_DELAY);
    let twin = async {
        match select(exam.hear(Side::Twin), late).await {
            Either::Left((twin, _)) => twin.map(Some),
            Either::Right((late, _)) => late.map(|()| None),
        }
    };
    let primary = heard(exam, exam.hear(Side::Primary));
    let (primary, twin) = try_join!(primary, heard(exam, twin))?;
    Ok(Pair { primary, twin })
}

async fn poll<E: Examination>(exam: &E, primary: &E::Answer, twin: &E::Answer) -> Ballot {
    let answers = settled(exam.ask_others()).await;
    answers
        .into_iter()
        .fold(Ballot::default(), |ballot, answer| {
            let sound = answer
                .ok()
                .filter(|answer| answer.appraisal().trouble.is_none());
            let agrees = |side| {
                sound
                    .as_ref()
                    .map(|answer| exam.compare(side, answer) == Agreement::Same)
            };
            match (agrees(primary), agrees(twin)) {
                (None, _) | (_, None) => Ballot {
                    errors: ballot.errors + 1,
                    ..ballot
                },
                (Some(true), _) => Ballot {
                    for_primary: ballot.for_primary + 1,
                    ..ballot
                },
                (Some(false), Some(true)) => Ballot {
                    for_twin: ballot.for_twin + 1,
                    ..ballot
                },
                (Some(false), Some(false)) => Ballot {
                    for_neither: ballot.for_neither + 1,
                    ..ballot
                },
            }
        })
}

async fn investigate<E: Examination>(
    exam: &E,
    primary: &E::Answer,
    twin: &E::Answer,
    rules: &Rules,
) {
    exam.note_mismatch();
    if rules.verifies_twins != 0 && exam.team_size() > 1 {
        exam.note_ballot(poll(exam, primary, twin).await);
    }
    exam.report_mismatch(primary, twin);
}

fn lost(trouble: Option<Trouble>) -> Option<Fault> {
    match trouble {
        Some(Trouble::Lost(fault)) => Some(fault),
        Some(Trouble::Refused(_)) | None => None,
    }
}

fn refused(trouble: Option<Trouble>) -> Option<Fault> {
    match trouble {
        Some(Trouble::Refused(fault)) => Some(fault),
        Some(Trouble::Lost(_)) | None => None,
    }
}

pub async fn examine<E: Examination>(exam: E, rules: Rules) -> Result<(), Fault> {
    let start = exam.now();
    let Pair { primary, twin } = hear_both(&exam, rules.twin_timeout).await?;
    let trouble = |answer: &E::Answer| answer.appraisal().trouble;
    let primary_trouble = trouble(&primary.answer);
    let twin_trouble = twin.answer.as_ref().and_then(trouble);
    exam.count_request();
    let primary_lost = lost(primary_trouble).inspect(|fault| exam.blame(Side::Primary, *fault));
    let twin_lost = match &twin.answer {
        None => {
            exam.count_timeout();
            None
        }
        Some(_) => lost(twin_trouble).inspect(|fault| exam.blame(Side::Twin, *fault)),
    };
    let answered = twin.answer.filter(|_| primary_lost.or(twin_lost).is_none());
    let faults = match (&answered, refused(primary_trouble), refused(twin_trouble)) {
        (None, _, _) => (primary_lost, twin_lost),
        (Some(_), _, Some(fault)) => {
            exam.blame(Side::Twin, fault);
            (None, Some(fault))
        }
        (Some(_), Some(fault), None) => {
            exam.blame(Side::Primary, fault);
            (Some(fault), None)
        }
        (Some(answer), None, None) => {
            exam.record_latency(primary.at - start, twin.at - start);
            if exam.compare(&primary.answer, answer) == Agreement::Different {
                investigate(&exam, &primary.answer, answer, &rules).await;
            }
            (None, None)
        }
    };
    if let (Some(primary), Some(twin)) = faults
        && primary.code != twin.code
    {
        exam.report(
            Event::info(c"TSSErrorMismatch")
                .unnamed()
                .once_per_second()
                .detail(c"TSSID", exam.twin_id())
                .detail(c"SSError", i64::from(primary.code.0))
                .detail(c"TSSError", i64::from(twin.code.0)),
        );
    }
    Ok(())
}
