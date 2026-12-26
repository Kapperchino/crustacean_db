use crustacean_runtime::fault::Fault;

use crate::tool::{
    choices::Choice,
    console::Console,
    settings::{Settings, Stop},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Secret {
    Certificates,
    Authorities,
    Password,
    Key,
    Peers,
}

struct Step {
    secret: Secret,
    choice: Choice,
    subject: Choice,
    title: &'static str,
}

const STEPS: [Step; 5] = [
    Step {
        secret: Secret::Certificates,
        choice: Choice::TlsCertificates,
        subject: Choice::TlsCertificates,
        title: "certificate path",
    },
    Step {
        secret: Secret::Authorities,
        choice: Choice::TlsAuthorities,
        subject: Choice::TlsAuthorities,
        title: "CA path",
    },
    Step {
        secret: Secret::Password,
        choice: Choice::TlsPassword,
        subject: Choice::TlsKey,
        title: "key path",
    },
    Step {
        secret: Secret::Key,
        choice: Choice::TlsKey,
        subject: Choice::TlsKey,
        title: "key path",
    },
    Step {
        secret: Secret::Peers,
        choice: Choice::TlsPeers,
        subject: Choice::TlsPeers,
        title: "peer verification",
    },
];

pub fn secure(
    settings: &Settings,
    console: &impl Console,
    apply: impl Fn(Secret, &str) -> Result<(), Fault>,
) -> Result<(), Stop> {
    let given = |choice| settings.text(choice).filter(|text| !text.is_empty());
    STEPS
        .iter()
        .filter_map(|step| Some((step, given(step.choice)?, given(step.subject)?)))
        .try_for_each(|(step, value, subject)| {
            apply(step.secret, value).map_err(|fault| {
                let title = step.title;
                let reason = console.reason(fault);
                console.complain(&format!(
                    "ERROR: cannot set TLS {title} to {subject} ({reason})\n"
                ));
                Stop::Refused
            })
        })
}

pub fn credentials(settings: &Settings, environment: &str) -> Vec<String> {
    let named = environment.split(':').filter(|path| !path.is_empty());
    let given = settings.credentials.iter().cloned();
    given.chain(named.map(str::to_owned)).collect()
}
