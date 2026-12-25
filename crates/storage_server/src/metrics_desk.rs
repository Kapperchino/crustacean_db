use std::convert::Infallible;

use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, ready, select, select_all},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Question {
    Watch,
    Split,
    Report,
    HotRanges,
    SplitPoints,
}

impl Question {
    pub const ALL: [Self; 5] = [
        Self::Watch,
        Self::Split,
        Self::Report,
        Self::HotRanges,
        Self::SplitPoints,
    ];
}

pub trait MetricsDesk: 'static {
    fn prepared(&self) -> Option<Operation<()>>;
    fn open(&self);
    fn asked(&self, question: Question) -> Operation<()>;
    fn answer(&self, question: Question);
    fn expire(&self);
    fn next_expiry(&self) -> Operation<()>;
}

enum Task {
    Answer(Question),
    Expire,
}

pub async fn serve_metrics(desk: impl MetricsDesk) -> Result<Infallible, Fault> {
    if let Some(prepared) = desk.prepared() {
        prepared.await?;
    }
    desk.open();
    let mut expiry: Operation<()> = ready(Ok(())).boxed_local();
    loop {
        match next_task(&desk, &mut expiry).await? {
            Task::Answer(question) => desk.answer(question),
            Task::Expire => {
                desk.expire();
                expiry = desk.next_expiry();
            }
        }
    }
}

async fn next_task(desk: &impl MetricsDesk, expiry: &mut Operation<()>) -> Result<Task, Fault> {
    let questions = Question::ALL.map(|question| desk.asked(question).map_ok(move |()| question));
    match select(select_all(questions), expiry).await {
        Either::Left(((question, _, _), _)) => question.map(Task::Answer),
        Either::Right((due, _)) => due.map(|()| Task::Expire),
    }
}
