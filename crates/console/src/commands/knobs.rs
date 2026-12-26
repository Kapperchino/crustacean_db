use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::tuple;
use crustacean_runtime::fault::Fault;

use crate::{
    alarm::Alarm,
    commands::{data::claimed, transactions::ask_for_description},
    desk::{Desk, Verdict},
    session::{Description, Extent, Session, Subject, interruptible},
    text::printable,
};

const NULL: &[u8] = &[0];

fn place(name: &[u8], class: Option<&Bytes>) -> Bytes {
    let class = class.map_or_else(|| Bytes::from_static(NULL), |class| tuple::bytes(class));
    [class, tuple::bytes(name)].concat().into()
}

pub async fn set<D: Desk>(
    session: &mut Session<D>,
    alarm: &mut Alarm<D>,
    name: &Bytes,
    value: &Bytes,
    class: Option<&Bytes>,
) -> Result<Verdict, Fault> {
    match claimed(session, Subject::Configuration, "setknob") {
        Verdict::Done => {
            let transaction = session.configuration()?;
            transaction.set(&place(name, class), value)?;
            match session.extent() {
                Extent::Open => session.description = Description::Owed,
                Extent::Single => {
                    alarm.silence();
                    let request =
                        "Please set a description for the change. Description must be non-empty\n";
                    let description = ask_for_description(&session.desk, request).await?;
                    session.describe(&description)?;
                    alarm.arm();
                    session.commit(&transaction).await?;
                }
            }
            Ok(Verdict::Done)
        }
        refused => {
            session.description = Description::Settled;
            Ok(refused)
        }
    }
}

pub async fn get<D: Desk>(
    session: &mut Session<D>,
    name: &Bytes,
    class: Option<&Bytes>,
) -> Result<Verdict, Fault> {
    match claimed(session, Subject::Configuration, "getknob") {
        Verdict::Done => {
            let transaction = session.configuration()?;
            let value = transaction.property(&place(name, class));
            let value = interruptible(&session.desk, value).await?;
            let class = class.map(|class| format!(" in configuration class {}", printable(class)));
            let knob = printable(name) + &class.unwrap_or_default();
            session.desk.tell(&match value {
                Some(value) => format!(
                    "`{knob}' is `{}'\n",
                    tuple::described(&value).map_err(Fault::genuine)?
                ),
                None => format!("`{knob}' is not found\n"),
            });
            Ok(Verdict::Done)
        }
        refused => Ok(refused),
    }
}
