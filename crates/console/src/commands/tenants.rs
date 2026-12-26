use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    desk::{Desk, Presence, Verdict},
    session::{Extent, Session},
    text::printable,
};

const USUAL: &str = "Using the default tenant\n";

fn refuse<D: Desk>(session: &Session<D>, complaint: &str) -> Verdict {
    session.desk.warn(complaint);
    Verdict::Failed
}

fn refuse_change<D: Desk>(session: &Session<D>) -> Verdict {
    let complaint = "ERROR: Tenant cannot be changed while a transaction is open\n";
    refuse(session, complaint)
}

pub fn show<D: Desk>(session: &Session<D>) -> Verdict {
    session.desk.tell(&match &session.tenant {
        None => USUAL.to_string(),
        Some(name) => format!("Using tenant `{}'\n", printable(name)),
    });
    Verdict::Done
}

pub async fn enter<D: Desk>(session: &mut Session<D>, name: &Bytes) -> Result<Verdict, Fault> {
    match session.extent() {
        Extent::Open => Ok(refuse_change(session)),
        Extent::Single => match session.enter(name).await? {
            Presence::Known => Ok(show(session)),
            Presence::Missing => {
                let complaint = format!("ERROR: Tenant `{}' does not exist\n", printable(name));
                Ok(refuse(session, &complaint))
            }
        },
    }
}

pub fn leave<D: Desk>(session: &mut Session<D>) -> Verdict {
    match session.extent() {
        Extent::Open => refuse_change(session),
        Extent::Single => {
            session.leave();
            show(session)
        }
    }
}
