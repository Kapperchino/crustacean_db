use crate::{own_wishes::Denial, wishes::Parameter};

const MOST_THREADS: i64 = if cfg!(unix) { 1024 } else { 1 };

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum NetworkRight {
    Forward,
    UseOneVersion,
    CallBackOnClientThreads,
    AddLibrary,
    AddFutureLibrary,
    AddLibraries,
    RefuseLocalClient,
    TellVersions,
    ServeAnotherClient,
    RefuseOneVersion,
    UseThreads,
    KeepCopiesIn,
    NameTraces,
    ShareTraceNames,
    IgnoreFailures,
    FailIncompatible,
    RetainCopies,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct NetworkGrant {
    pub right: NetworkRight,
    pub amount: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub versions: Versions,
    pub setup: Setup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versions {
    One,
    Many,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setup {
    Ahead,
    Begun,
}

impl From<NetworkRight> for NetworkGrant {
    fn from(right: NetworkRight) -> Self {
        Self { right, amount: 0 }
    }
}

fn threads(parameter: Parameter<'_>, setup: Setup) -> Result<NetworkGrant, Denial> {
    parameter.filled()?;
    match setup {
        Setup::Begun => Err(Denial::AlreadyUsed),
        Setup::Ahead => Ok(NetworkGrant {
            right: NetworkRight::UseThreads,
            amount: parameter.number(1..=MOST_THREADS)?,
        }),
    }
}

impl NetworkGrant {
    pub fn asked(
        option: i32,
        parameter: Parameter<'_>,
        progress: Progress,
    ) -> Result<Self, Denial> {
        let plainly = |right: NetworkRight| Ok(parameter.absent().map(|()| right.into())?);
        let filled = |right: NetworkRight| Ok(parameter.filled().map(|()| right.into())?);
        match (option, progress.versions) {
            (36, _) => Ok(parameter
                .present()
                .map(|_| NetworkRight::NameTraces.into())?),
            (37, _) => plainly(NetworkRight::ShareTraceNames),
            (60, _) => plainly(NetworkRight::UseOneVersion),
            (61, _) => plainly(NetworkRight::CallBackOnClientThreads),
            (62, _) => filled(NetworkRight::AddLibrary),
            (63, _) => filled(NetworkRight::AddLibraries),
            (64, _) => plainly(NetworkRight::RefuseLocalClient),
            (65, _) => threads(parameter, progress.setup),
            (66, _) => filled(NetworkRight::AddFutureLibrary),
            (67, _) => plainly(NetworkRight::RetainCopies),
            (68, _) => plainly(NetworkRight::IgnoreFailures),
            (69, _) => plainly(NetworkRight::FailIncompatible),
            (72, Versions::Many) => Ok(NetworkRight::RefuseOneVersion.into()),
            (72, Versions::One) => Err(Denial::AlreadyUsed),
            (91, _) => filled(NetworkRight::KeepCopiesIn),
            (1000, _) => Ok(NetworkRight::TellVersions.into()),
            (1001, _) => Ok(NetworkRight::ServeAnotherClient.into()),
            _ => Ok(NetworkRight::Forward.into()),
        }
    }
}
