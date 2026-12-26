use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    desk::{Desk, Verdict},
    session::{Extent, Session},
    switches::{Catalogue, Refusal},
    text::visible,
};

pub fn list<D: Desk>(session: &Session<D>, catalogue: &Catalogue) -> Verdict {
    match session.switches().is_empty() {
        true => session.desk.warn("There are no options enabled\n"),
        false => {
            let listing = catalogue.listing(session.switches());
            session
                .desk
                .tell(&format!("\nCurrently enabled options:\n\n{listing}\n"));
        }
    }
    Verdict::Done
}

fn refused<D: Desk>(session: &Session<D>, name: &Bytes, fault: Fault) -> Verdict {
    let event = Event::new(Severity::Warning, c"CLISetOptionError").unnamed();
    let event = event.because(fault).detail(c"Option", name);
    session.desk.host().report(event);
    Verdict::Failed
}

fn complained<D: Desk>(session: &Session<D>, name: &Bytes, refusal: &Refusal) -> Verdict {
    session.desk.complain(&refusal.complaint());
    let code = match refusal {
        Refusal::Unknown(_) => ErrorCode::INVALID_OPTION,
        Refusal::Unexpected | Refusal::Missing | Refusal::NotANumber(_) => {
            ErrorCode::INVALID_OPTION_VALUE
        }
    };
    refused(session, name, Fault::genuine(code))
}

fn tell<D: Desk>(session: &Session<D>, state: &str) -> Verdict {
    let scope = match session.extent() {
        Extent::Single => "all transactions",
        Extent::Open => "current transaction",
    };
    session.desk.tell(&format!("Option {state} for {scope}\n"));
    Verdict::Done
}

pub fn enable<D: Desk>(
    session: &mut Session<D>,
    catalogue: &Catalogue,
    name: &Bytes,
    argument: Option<&Bytes>,
) -> Verdict {
    match catalogue.choose(name, argument) {
        Err(refusal) => complained(session, name, &refusal),
        Ok(chosen) => match session.enable(chosen) {
            Ok(()) => tell(session, "enabled"),
            Err(fault) => refused(session, name, fault),
        },
    }
}

pub fn disable<D: Desk>(
    session: &mut Session<D>,
    catalogue: &Catalogue,
    name: Option<&Bytes>,
) -> Verdict {
    let fail = |complaint| {
        session.desk.warn(complaint);
        Verdict::Failed
    };
    match (session.extent(), name) {
        (Extent::Open, _) => {
            fail("ERROR: Cannot turn option off when using a transaction created with `begin'\n")
        }
        (Extent::Single, None) => {
            fail("ERROR: Cannot specify option argument when turning option off\n")
        }
        (Extent::Single, Some(name)) => match catalogue.find(name) {
            Err(refusal) => complained(session, name, &refusal),
            Ok(switch) => {
                session.disable(switch.code);
                tell(session, "disabled")
            }
        },
    }
}

pub fn misspell<D: Desk>(session: &Session<D>, state: &[u8]) -> Verdict {
    session.desk.warn(&format!(
        "ERROR: Invalid option state `{}': option must be turned `on' or `off'\n",
        visible(state)
    ));
    Verdict::Failed
}
