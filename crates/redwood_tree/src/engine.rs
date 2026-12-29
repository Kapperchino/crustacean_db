use crustacean_runtime::{
    fault::{Fault, Origin},
    host::Operation,
};

use crustacean_core::error::ErrorCode;

pub trait Opening: 'static {
    fn report_start(&self);
    fn open(&self) -> Operation<()>;
    fn adopt(&self);
}

pub async fn open_engine(opening: impl Opening) -> Result<(), Fault> {
    opening.report_start();
    opening.open().await?;
    opening.adopt();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inspection {
    Waived,
    Due,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Sound,
    Failed,
}

pub trait Retirement: 'static {
    fn begin(&self);
    fn inspection(&self) -> Inspection;
    fn last_commit(&self) -> Operation<()>;
    fn forget_commit(&self);
    fn health(&self) -> Health;
    fn clear_and_audit(&self) -> Operation<()>;
    fn dismiss_users(&self);
    fn close_tree(&self) -> Operation<()>;
    fn finish(&self);
}

pub async fn retire_engine(retirement: impl Retirement) -> Result<(), Fault> {
    retirement.begin();
    match retirement.inspection() {
        Inspection::Due => inspect(&retirement).await?,
        Inspection::Waived => retirement.forget_commit(),
    }
    retirement.dismiss_users();
    retirement.close_tree().await?;
    retirement.finish();
    Ok(())
}

async fn inspect(retirement: &impl Retirement) -> Result<(), Fault> {
    retirement.last_commit().await?;
    match retirement.health() {
        Health::Sound => excuse(retirement.clear_and_audit().await),
        Health::Failed => Ok(()),
    }
}

fn excuse(audit: Result<(), Fault>) -> Result<(), Fault> {
    match audit {
        Err(Fault {
            code,
            origin: Origin::Genuine,
        }) if code != ErrorCode::UNEXPECTED_ENCODING_TYPE => {
            Err(Fault::violated("a disposed tree passes its audit"))
        }
        _ => Ok(()),
    }
}
