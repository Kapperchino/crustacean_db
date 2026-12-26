use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    alarm::Alarm,
    desk::{Desk, Verdict},
    session::{Description, Extent, Session, Subject, interruptible},
};

const REQUEST: &str = "Please set a description for the change. Description must be non-empty.\n";
const IDLE: &str = "ERROR: No active transaction\n";

pub async fn ask_for_description<D: Desk>(desk: &D, request: &str) -> Result<Bytes, Fault> {
    let mut description = Bytes::new();
    while description.is_empty() {
        desk.tell(request);
        let line = interruptible(desk, desk.read_line("description: ")).await?;
        description = line.unwrap_or_default();
    }
    Ok(description)
}

pub fn begin<D: Desk>(session: &mut Session<D>) -> Result<Verdict, Fault> {
    match session.extent() {
        Extent::Open => {
            session.desk.warn("ERROR: Already in transaction\n");
            Ok(Verdict::Failed)
        }
        Extent::Single => {
            session.open()?;
            session.desk.tell("Transaction started\n");
            Ok(Verdict::Done)
        }
    }
}

pub async fn commit<D: Desk>(
    session: &mut Session<D>,
    alarm: &mut Alarm<D>,
    description: Option<&Bytes>,
) -> Result<Verdict, Fault> {
    match (session.extent(), session.finished()) {
        (Extent::Open, Some(transaction)) => {
            if let (Description::Owed, None) = (session.description, description) {
                alarm.silence();
                let description = ask_for_description(&session.desk, REQUEST).await?;
                session.describe(&description)?;
            }
            alarm.arm();
            if let (Some(description), false) = (description, session.subject == Subject::Data) {
                session.describe(description)?;
            }
            session.commit(&transaction).await?;
            session.description = Description::Settled;
            session.subject = Subject::Undecided;
            session.close();
            Ok(Verdict::Done)
        }
        (Extent::Single, _) | (Extent::Open, None) => Ok(refuse(session)),
    }
}

fn refuse<D: Desk>(session: &Session<D>) -> Verdict {
    session.desk.warn(IDLE);
    Verdict::Failed
}

pub fn reset<D: Desk>(session: &mut Session<D>) -> Result<Verdict, Fault> {
    match session.extent() {
        Extent::Single => Ok(refuse(session)),
        Extent::Open => {
            session.reset()?;
            session.desk.tell("Transaction reset\n");
            Ok(Verdict::Done)
        }
    }
}

pub fn roll_back<D: Desk>(session: &mut Session<D>) -> Verdict {
    match session.extent() {
        Extent::Single => refuse(session),
        Extent::Open => {
            session.close();
            session.desk.tell("Transaction rolled back\n");
            Verdict::Done
        }
    }
}
