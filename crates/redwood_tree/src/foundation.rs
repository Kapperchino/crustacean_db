use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::{Fault, Origin};

pub const FORMAT: u32 = 17;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Encoding {
    Checksum,
    Xor,
    Aes,
    AuthenticatedAes,
}

impl Encoding {
    pub fn parse(stored: u32) -> Option<Self> {
        match stored {
            0 => Some(Self::Checksum),
            1 => Some(Self::Xor),
            2 => Some(Self::Aes),
            3 => Some(Self::AuthenticatedAes),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Mode {
    Disabled,
    DomainAware,
    ClusterAware,
}

impl Mode {
    pub fn parse(stored: u32) -> Option<Self> {
        match stored {
            0 => Some(Self::Disabled),
            1 => Some(Self::DomainAware),
            2 => Some(Self::ClusterAware),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Authentication {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum World {
    Real,
    Simulated { seed: u64, origin: Origin },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wishes {
    pub mode: Option<Mode>,
    pub encoding: Option<Encoding>,
    pub authentication: Authentication,
    pub world: World,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub format: u32,
    pub mode: Mode,
    pub encoding: Option<Encoding>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Objection {
    UnknownFormat,
    OtherMode,
    OtherEncoding,
    Unfit {
        required: Encoding,
        actual: Encoding,
    },
}

impl Objection {
    fn fault(self) -> Fault {
        Fault::genuine(match self {
            Self::UnknownFormat => ErrorCode::UNSUPPORTED_FORMAT_VERSION,
            Self::OtherEncoding => ErrorCode::UNEXPECTED_ENCODING_TYPE,
            Self::OtherMode | Self::Unfit { .. } => ErrorCode::ENCRYPT_MODE_MISMATCH,
        })
    }
}

pub trait Site {
    fn header(&self) -> Result<Option<Header>, Fault>;
    fn wishes(&self) -> Wishes;
    fn announce(&self, mode: Mode);
    fn report(&self, objection: Objection);
    fn adopt(&self, mode: Mode, encoding: Encoding) -> Result<(), Fault>;
    fn begin(&self);
    fn resume(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Foundation {
    New,
    Existing,
}

pub fn lay(site: &impl Site) -> Result<Foundation, Fault> {
    match site.header()? {
        None => begin(site).map(|()| Foundation::New),
        Some(header) => resume(site, header).map(|()| Foundation::Existing),
    }
}

fn begin(site: &impl Site) -> Result<(), Fault> {
    let wishes = site.wishes();
    let mode = wishes.mode.ok_or(Fault {
        code: ErrorCode::STORAGE_ENGINE_NOT_INITIALIZED,
        origin: match wishes.world {
            World::Real => Origin::Genuine,
            World::Simulated { origin, .. } => origin,
        },
    })?;
    site.announce(mode);
    let encoding = agreed(site, settle(mode, wishes.encoding, wishes))?;
    site.adopt(mode, encoding)?;
    site.begin();
    Ok(())
}

fn resume(site: &impl Site, header: Header) -> Result<(), Fault> {
    let wishes = site.wishes();
    let mode = agreed(site, recognize(header, wishes))?;
    site.announce(mode);
    let stored = header
        .encoding
        .ok_or_else(|| Fault::violated("a stored tree names its encoding"))?;
    let encoding = agreed(site, confirm(mode, stored, wishes))?;
    site.adopt(mode, encoding)?;
    site.resume()
}

fn agreed<T>(site: &impl Site, decision: Result<T, Objection>) -> Result<T, Fault> {
    decision.map_err(|objection| {
        site.report(objection);
        objection.fault()
    })
}

fn recognize(header: Header, wishes: Wishes) -> Result<Mode, Objection> {
    match (header.format, wishes.mode) {
        (FORMAT, Some(wanted)) if wanted != header.mode => Err(Objection::OtherMode),
        (FORMAT, _) => Ok(header.mode),
        _ => Err(Objection::UnknownFormat),
    }
}

fn confirm(mode: Mode, stored: Encoding, wishes: Wishes) -> Result<Encoding, Objection> {
    match wishes.encoding {
        Some(wanted) if wanted != stored => Err(Objection::OtherEncoding),
        _ => settle(mode, Some(stored), wishes),
    }
}

fn settle(mode: Mode, requested: Option<Encoding>, wishes: Wishes) -> Result<Encoding, Objection> {
    let required = match (mode, wishes.authentication) {
        (Mode::Disabled, _) => Encoding::Checksum,
        (_, Authentication::Present) => Encoding::AuthenticatedAes,
        (_, Authentication::Absent) => Encoding::Aes,
    };
    match (requested, required, wishes.world) {
        (None, Encoding::Checksum, World::Simulated { seed, .. }) if seed % 2 == 0 => {
            Ok(Encoding::Xor)
        }
        (Some(Encoding::Xor), Encoding::Checksum, World::Simulated { .. }) => Ok(Encoding::Xor),
        (Some(actual), required, _) if actual != required => {
            Err(Objection::Unfit { required, actual })
        }
        _ => Ok(required),
    }
}
