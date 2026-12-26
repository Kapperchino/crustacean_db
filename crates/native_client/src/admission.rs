use crustacean_core::{error::ErrorCode, system::METADATA_VERSION};

const SYSTEM_KEYS: &[u8] = b"\xff";
const REQUIRED_METADATA_OPERAND: [u8; 14] = [0; 14];
const VERSIONSTAMP: usize = 10;
const POSITION: usize = 4;
const FIRST_API_WITH_NEW_OPERATIONS: i32 = 510;
const FIRST_API_WITH_LONG_POSITIONS: i32 = 520;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Addressing {
    Plain,
    Raw,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Limits {
    pub key: usize,
    pub system_key: usize,
    pub tenant_prefix: usize,
    pub value: usize,
}

impl Limits {
    pub fn longest(&self, key: &[u8], addressing: Addressing) -> usize {
        match (key.starts_with(SYSTEM_KEYS), addressing) {
            (true, _) => self.system_key,
            (false, Addressing::Plain) => self.key,
            (false, Addressing::Raw) => self.key + self.tenant_prefix,
        }
    }

    pub fn admit(&self, key: &[u8], value: &[u8], addressing: Addressing) -> Result<(), ErrorCode> {
        match (
            key.len() > self.longest(key, addressing),
            value.len() > self.value,
        ) {
            (true, _) => Err(ErrorCode::KEY_TOO_LARGE),
            (false, true) => Err(ErrorCode::VALUE_TOO_LARGE),
            (false, false) => Ok(()),
        }
    }

    pub fn shortened<'a>(&self, begin: &'a [u8], end: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
        let clip = |key: &'a [u8]| &key[..key.len().min(self.longest(key, Addressing::Raw) + 1)];
        Some((clip(begin), clip(end))).filter(|(begin, end)| begin < end)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Operation {
    Add = 2,
    LegacyAnd = 6,
    Or = 7,
    Xor = 8,
    AppendIfFits = 9,
    Max = 12,
    LegacyMin = 13,
    SetVersionstampedKey = 14,
    SetVersionstampedValue = 15,
    ByteMin = 16,
    ByteMax = 17,
    Min = 18,
    And = 19,
    CompareAndClear = 20,
}

impl TryFrom<u32> for Operation {
    type Error = ErrorCode;

    fn try_from(code: u32) -> Result<Self, ErrorCode> {
        match code {
            2 => Ok(Self::Add),
            6 => Ok(Self::LegacyAnd),
            7 => Ok(Self::Or),
            8 => Ok(Self::Xor),
            9 => Ok(Self::AppendIfFits),
            12 => Ok(Self::Max),
            13 => Ok(Self::LegacyMin),
            14 => Ok(Self::SetVersionstampedKey),
            15 => Ok(Self::SetVersionstampedValue),
            16 => Ok(Self::ByteMin),
            17 => Ok(Self::ByteMax),
            18 => Ok(Self::Min),
            19 => Ok(Self::And),
            20 => Ok(Self::CompareAndClear),
            _ => Err(ErrorCode::INVALID_MUTATION_TYPE),
        }
    }
}

impl Operation {
    fn current(self, api_version: i32) -> Self {
        match (self, api_version >= FIRST_API_WITH_NEW_OPERATIONS) {
            (Self::LegacyMin, true) => Self::Min,
            (Self::LegacyAnd, true) => Self::And,
            (operation, _) => operation,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Writer<'a> {
    pub api_version: i32,
    pub addressing: Addressing,
    pub first_forbidden_key: &'a [u8],
    pub limits: Limits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Atomic {
    pub operation: Operation,
    pub key_padding: usize,
    pub operand_padding: usize,
}

fn required(holds: bool, code: ErrorCode) -> Result<(), ErrorCode> {
    holds.then_some(()).ok_or(code)
}

fn holds_position(operand: &[u8], padding: usize) -> bool {
    let position = match padding {
        0 => operand
            .last_chunk::<POSITION>()
            .map(|position| i32::from_le_bytes(*position)),
        _ => Some(0),
    };
    let room = operand.len() + padding;
    position
        .and_then(|position| usize::try_from(position).ok())
        .is_some_and(|position| position + VERSIONSTAMP + POSITION <= room)
}

impl Writer<'_> {
    fn may_change(&self, code: u32, key: &[u8], operand: &[u8]) -> Result<(), ErrorCode> {
        match key == METADATA_VERSION {
            true => required(
                code == Operation::SetVersionstampedValue as u32
                    && operand == REQUIRED_METADATA_OPERAND,
                ErrorCode::CLIENT_INVALID_OPERATION,
            ),
            false => required(
                key < self.first_forbidden_key,
                ErrorCode::KEY_OUTSIDE_LEGAL_RANGE,
            ),
        }
    }

    pub fn admit(&self, code: u32, key: &[u8], operand: &[u8]) -> Result<Atomic, ErrorCode> {
        self.may_change(code, key, operand)?;
        let operation = Operation::try_from(code)?.current(self.api_version);
        self.limits.admit(key, operand, self.addressing)?;
        let has_short_positions = self.api_version < FIRST_API_WITH_LONG_POSITIONS;
        let (key_padding, operand_padding) = match (operation, has_short_positions) {
            (Operation::SetVersionstampedKey, true) => (2, 0),
            (Operation::SetVersionstampedValue, true) => (0, POSITION),
            _ => (0, 0),
        };
        required(
            operation != Operation::SetVersionstampedValue
                || holds_position(operand, operand_padding),
            ErrorCode::CLIENT_INVALID_OPERATION,
        )?;
        Ok(Atomic {
            operation,
            key_padding,
            operand_padding,
        })
    }
}
