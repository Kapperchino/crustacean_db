use std::convert::Infallible;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    Found,
    Missing,
}

pub trait Inquiry: 'static {
    fn version(&self) -> Version;
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn report(&self) -> Result<(), Fault>;
    fn check(&self) -> Result<(), Fault>;
    fn answer(&self) -> Lookup;
    fn fail(&self, fault: &Fault);
}

pub async fn describe_checkpoint(request: impl Inquiry) -> Result<(), Fault> {
    request.made_durable(request.version().next()).await?;
    request.report()?;
    let answered = request.check().and_then(|()| match request.answer() {
        Lookup::Found => Ok(()),
        Lookup::Missing => Err(Fault::genuine(ErrorCode::CHECKPOINT_NOT_FOUND)),
    });
    if let Err(fault) = answered {
        request.fail(&fault);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Content {
    Files,
    Rows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ending {
    Finished,
    Abandoned,
    Failed,
    Broken,
}

impl Ending {
    fn new(content: Content, code: ErrorCode) -> Self {
        match (code, content) {
            (ErrorCode::END_OF_STREAM | ErrorCode::CHECKPOINT_NOT_FOUND, _) => Self::Finished,
            (ErrorCode::OPERATION_OBSOLETE, Content::Files) => Self::Abandoned,
            (_, Content::Files) => Self::Broken,
            (_, Content::Rows) => Self::Failed,
        }
    }
}

pub trait Transfer: 'static {
    fn content(&self) -> Content;
    fn take_slot(&self) -> Option<Operation<()>>;
    fn hold_slot(&self);
    fn find(&self) -> Result<Lookup, Fault>;
    fn open(&self) -> Operation<()>;
    fn start(&self) -> Result<(), Fault>;
    fn next(&self) -> Operation<()>;
    fn has_room(&self) -> Operation<()>;
    fn send(&self) -> Result<(), Fault>;
    fn report_end(&self, fault: &Fault);
    fn report_failure(&self, fault: &Fault);
    fn close(&self) -> Option<Operation<()>>;
}

pub async fn send_checkpoint(transfer: impl Transfer) -> Result<(), Fault> {
    if let Some(slot) = transfer.take_slot() {
        slot.await?;
        transfer.hold_slot();
    }
    match transfer.find()? {
        Lookup::Missing => Ok(()),
        Lookup::Found => {
            let reading = Reading(Some(&transfer));
            let Err(fault) = send_parts(&transfer).await;
            reading.conclude();
            finish(&transfer, fault).await
        }
    }
}

async fn send_parts(transfer: &impl Transfer) -> Result<Infallible, Fault> {
    transfer.open().await?;
    transfer.start()?;
    loop {
        transfer.next().await?;
        transfer.has_room().await?;
        transfer.send()?;
    }
}

async fn finish(transfer: &impl Transfer, fault: Fault) -> Result<(), Fault> {
    let ending = Ending::new(transfer.content(), fault.code);
    match ending {
        Ending::Finished => transfer.report_end(&fault),
        Ending::Abandoned => {}
        Ending::Failed | Ending::Broken => transfer.report_failure(&fault),
    }
    if let Some(closed) = transfer.close() {
        closed.await?;
    }
    match ending {
        Ending::Broken => Err(fault),
        Ending::Finished | Ending::Abandoned | Ending::Failed => Ok(()),
    }
}

struct Reading<'a, T: Transfer>(Option<&'a T>);

impl<T: Transfer> Reading<'_, T> {
    fn conclude(mut self) {
        self.0 = None;
    }
}

impl<T: Transfer> Drop for Reading<'_, T> {
    fn drop(&mut self) {
        if let Some(transfer) = self.0 {
            transfer.report_failure(&Fault::CANCELLED);
            drop(transfer.close());
        }
    }
}
