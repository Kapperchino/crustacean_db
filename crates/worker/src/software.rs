use std::{
    cmp::Ordering,
    ffi::CStr,
    fmt::{Display, Formatter},
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_wire::{greeting::ProtocolVersion, packet::decode, table, uid::Uid};

use crate::{
    cabinet::{Access, Cabinet, Paper, Search, sought},
    stamped::{opened, stamped},
};

pub const VERSIONS: &str = "sw-version";

table!(SoftwareVersion = 13943914 => {
    newest: u64,
    last_run: u64,
    lowest_compatible: u64,
});

const FRAME: [u16; 20] = [
    28, 0, 50282, 212, 0, 0, 6, 8, 4, 10, 28, 4, 12, 20, 16, 0, 4, 0, 18, 0,
];

impl SoftwareVersion {
    pub const UNKNOWN: Self = Self {
        newest: 0,
        last_run: 0,
        lowest_compatible: 0,
    };

    fn encoded(&self) -> Vec<u8> {
        let versions = [self.newest, self.last_run, self.lowest_compatible];
        FRAME
            .into_iter()
            .flat_map(u16::to_le_bytes)
            .chain(versions.into_iter().flat_map(u64::to_le_bytes))
            .collect()
    }

    fn succession(&self, running: Running) -> Succession {
        let current = running.current.version();
        let known = [self.newest, self.last_run, self.lowest_compatible]
            .iter()
            .all(|version| *version != 0);
        match (known, current.cmp(&self.newest)) {
            (false, _) | (_, Ordering::Greater) => Succession::Record(Self {
                newest: current,
                last_run: current,
                lowest_compatible: running.lowest_compatible.version(),
            }),
            (true, Ordering::Less) => Succession::Record(Self {
                last_run: current,
                ..self.clone()
            }),
            (true, Ordering::Equal) => Succession::Keep,
        }
    }
}

impl Display for SoftwareVersion {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let Self {
            newest,
            last_run,
            lowest_compatible,
        } = self;
        write!(
            formatter,
            "Newest: 0x{newest:016X}, Last: 0x{last_run:016X}, MinCompatible: 0x{lowest_compatible:016X}"
        )
    }
}

enum Succession {
    Keep,
    Record(SoftwareVersion),
}

#[derive(Clone, Copy, Debug)]
pub struct Running {
    pub current: ProtocolVersion,
    pub lowest_compatible: ProtocolVersion,
}

pub async fn compatible(
    host: &impl Host,
    cabinet: &impl Cabinet,
    current: ProtocolVersion,
) -> Result<SoftwareVersion, Fault> {
    let search = sought(cabinet, VERSIONS, Access::ReadOnly).await;
    let saved = match &search {
        Err(fault) => Err(*fault),
        Ok(Search::Missing) => {
            host.report(Event::info(c"NoPreviousSWVersion").by(Reporter::Nobody));
            Ok(SoftwareVersion::UNKNOWN)
        }
        Ok(Search::Found(paper)) => recorded(host, paper, current).await,
    };
    saved.inspect_err(|fault| lament(host, c"OpenReadSWVersionFileError", fault))
}

async fn recorded(
    host: &impl Host,
    paper: &impl Paper,
    current: ProtocolVersion,
) -> Result<SoftwareVersion, Fault> {
    let corrupt = Fault::genuine(ErrorCode::FILE_CORRUPT);
    let length = paper.size().await?;
    let contents = Some(paper.read(length).await?)
        .filter(|contents| length != 0 && contents.len() as i64 == length)
        .ok_or(corrupt)?;
    let saved: SoftwareVersion = decode(opened(host, contents)?).map_err(|_| corrupt)?;
    Some(saved)
        .filter(|saved| current.version() >= ProtocolVersion(saved.lowest_compatible).version())
        .ok_or(Fault::genuine(ErrorCode::INCOMPATIBLE_SOFTWARE_VERSION))
}

pub async fn record(
    host: &impl Host,
    cabinet: &impl Cabinet,
    writer: ProtocolVersion,
    version: SoftwareVersion,
) -> Result<(), Fault> {
    let sound = Some(version)
        .filter(|version| version.last_run >= version.lowest_compatible)
        .ok_or_else(|| Fault::violated("the running version is not older than it allows"))?;
    let mut held = None;
    replaced(cabinet, writer, &sound, &mut held)
        .await
        .inspect_err(|fault| lament(host, c"OpenWriteSWVersionFileError", fault))
}

async fn replaced<C: Cabinet>(
    cabinet: &C,
    writer: ProtocolVersion,
    version: &SoftwareVersion,
    held: &mut Option<C::Paper>,
) -> Result<(), Fault> {
    sought(cabinet, VERSIONS, Access::ReadOnly).await?;
    let paper = held.insert(cabinet.open(VERSIONS, Access::Replacement).await?);
    paper
        .write(stamped(writer.for_objects(), &version.encoded()))
        .await?;
    paper.sync().await
}

pub async fn checked(
    host: impl Host,
    cabinet: impl Cabinet,
    process: Uid,
    running: Running,
) -> Result<(), Fault> {
    let entity = Reporter::Entity([process.first, process.second]);
    let refused = |fault: &Fault| {
        host.report(
            Event::new(Severity::Alarm, c"SWVersionCompatibilityCheckError")
                .by(entity)
                .because(*fault),
        );
    };
    let noted = |kind: &'static CStr, version: &SoftwareVersion| {
        host.report(
            Event::info(kind)
                .by(entity)
                .detail(c"SWVersion", version.to_string()),
        );
    };
    let saved = compatible(&host, &cabinet, running.current)
        .await
        .inspect_err(refused)?;
    noted(c"SWVersionCompatible", &saved);
    match saved.succession(running) {
        Succession::Keep => {}
        Succession::Record(version) => {
            record(&host, &cabinet, running.current, version).await?;
        }
    }
    let verified = compatible(&host, &cabinet, running.current)
        .await
        .inspect_err(refused)?;
    noted(c"VerifiedNewSoftwareVersion", &verified);
    Ok(())
}

fn lament(host: &impl Host, kind: &'static CStr, fault: &Fault) {
    match fault.code {
        ErrorCode::OPERATION_CANCELLED => {}
        _ => host.report(
            Event::new(Severity::Alarm, kind)
                .by(Reporter::Nobody)
                .because(*fault),
        ),
    }
}
