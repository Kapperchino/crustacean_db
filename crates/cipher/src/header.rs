use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use xxhash_rust::xxh3::xxh3_64;

use crate::{
    digest::Algorithm,
    key::{Keys, Seal},
    stream::Vector,
};

pub const COUNTER_MODE: u8 = 1;
pub const LONGEST_HEADER: usize = 110;

const FLAGS_VERSION: i32 = 1;
const LAYOUT_VERSION: i32 = 1;
const FLAGS_BYTES: usize = 3;
const CHOICE_BYTES: usize = 2;
const VERSION_BYTES: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Unauthenticated,
    Single,
    Unassigned,
}

impl Mode {
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Unauthenticated),
            1 => Some(Self::Single),
            2 => Some(Self::Unassigned),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flags {
    pub cipher: u8,
    pub mode: u8,
    pub algorithm: u8,
}

impl Flags {
    pub fn protection(&self) -> Result<Option<Algorithm>, Fault> {
        match Mode::from_code(self.mode) {
            Some(Mode::Unauthenticated) => Ok(None),
            Some(Mode::Single) => Algorithm::from_code(self.algorithm)
                .map(Some)
                .ok_or_else(|| Fault::violated("a header names a known algorithm")),
            Some(Mode::Unassigned) | None => Err(Fault::violated("a header carries one token")),
        }
    }

    fn is_known(&self) -> bool {
        self.cipher == COUNTER_MODE && Mode::from_code(self.mode).is_some()
    }

    pub fn inspect(&self, host: &impl Host, found: i32, expected: i32) -> Result<(), Fault> {
        match found == expected && self.is_known() {
            true => Ok(()),
            false => {
                let kind = c"BlobCipherVerifyEncryptBlobHeader";
                let event = Event::new(Severity::Warning, kind)
                    .detail(c"HeaderVersion", i64::from(found))
                    .detail(c"ExpectedVersion", i64::from(expected))
                    .detail(c"EncryptCipherMode", i64::from(self.cipher))
                    .detail(c"ExpectedCipherMode", i64::from(COUNTER_MODE))
                    .detail(c"EncryptHeaderAuthTokenMode", i64::from(self.mode));
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Versions {
    pub flags: i32,
    pub plain: i32,
    pub hmac: i32,
    pub cmac: i32,
}

impl Versions {
    pub const NEWEST: Self = Self {
        flags: FLAGS_VERSION,
        plain: LAYOUT_VERSION,
        hmac: LAYOUT_VERSION,
        cmac: LAYOUT_VERSION,
    };

    pub fn admit_flags(&self, host: &impl Host, version: i32) -> Result<(), Fault> {
        match version > self.flags {
            false => Ok(()),
            true => {
                let event = Event::info(c"EncryptHeaderUnsupportedFlagVersion")
                    .detail(c"MaxSupportedVersion", i64::from(self.flags))
                    .detail(c"Version", i64::from(version));
                host.report(event);
                Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED))
            }
        }
    }

    pub fn admit_layout(&self, host: &impl Host, flags: Flags, version: i32) -> Result<(), Fault> {
        match flags.cipher {
            COUNTER_MODE => Ok(()),
            cipher => {
                let event = Event::info(c"EncryptHeaderUnsupportedEncryptCipherMode")
                    .detail(c"MaxSupportedVersion", i64::from(self.flags))
                    .detail(c"CipherMode", i64::from(cipher));
                host.report(event);
                Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED))
            }
        }?;
        let supported = self.newest(flags)?;
        match supported.filter(|newest| version <= *newest) {
            Some(_) => Ok(()),
            None => {
                let event = Event::info(c"EncryptHeaderUnsupportedEncryptAuthToken")
                    .detail(c"CipherMode", i64::from(flags.cipher))
                    .detail(c"AuthMode", i64::from(flags.mode))
                    .detail(c"AuthAlgo", i64::from(flags.algorithm))
                    .detail(c"AlgoHeaderVersion", i64::from(version))
                    .detail(c"MaxSsupportedVersion", supported.map_or(-1, i64::from));
                host.report(event);
                Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED))
            }
        }
    }

    fn newest(&self, flags: Flags) -> Result<Option<i32>, Fault> {
        match (
            Mode::from_code(flags.mode),
            Algorithm::from_code(flags.algorithm),
        ) {
            (Some(Mode::Unauthenticated), _) => Ok(Some(self.plain)),
            (Some(Mode::Single), Some(Algorithm::HmacSha256)) => Ok(Some(self.hmac)),
            (Some(Mode::Single), Some(Algorithm::Aes256Cmac)) => Ok(Some(self.cmac)),
            (Some(Mode::Single), None) => Ok(None),
            (Some(Mode::Unassigned) | None, _) => {
                Err(Fault::violated("a header carries at most one token"))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proof {
    pub algorithm: Algorithm,
    pub seal: Seal,
    pub token: Vec<u8>,
}

impl Proof {
    fn blank(&self) -> Self {
        Self {
            token: vec![0; self.algorithm.token_bytes()],
            ..self.clone()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub flags: Flags,
    pub version: i32,
    pub text: Seal,
    pub vector: Vector,
    pub proof: Option<Proof>,
}

pub fn header_bytes(
    host: &impl Host,
    flags_version: i32,
    version: i32,
    flags: Flags,
) -> Result<usize, Fault> {
    let refused = |event: Event| {
        host.report(event);
        Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED))
    };
    match (flags_version, version, flags.cipher) {
        (FLAGS_VERSION, LAYOUT_VERSION, COUNTER_MODE) => Ok(()),
        (FLAGS_VERSION, LAYOUT_VERSION, _) => Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED)),
        (FLAGS_VERSION, version, _) => refused(
            Event::info(c"BlobCipherGetHeaderSizeInvalidAlgoVersion")
                .detail(c"AlgoVersion", i64::from(version)),
        ),
        (version, _, _) => refused(
            Event::info(c"BlobCipherGetHeaderSizeInvalidFlagVersion")
                .detail(c"FlagVersion", i64::from(version)),
        ),
    }?;
    let proof = match (
        Mode::from_code(flags.mode),
        Algorithm::from_code(flags.algorithm),
    ) {
        (Some(Mode::Unauthenticated), _) => Ok(0),
        (_, Some(algorithm)) => Ok(Seal::BYTES + algorithm.token_bytes()),
        (_, None) => Err(Fault::violated("an authenticated header has an algorithm")),
    }?;
    Ok(FLAGS_BYTES + CHOICE_BYTES + VERSION_BYTES + Seal::BYTES + size_of::<Vector>() + proof)
}

impl Header {
    pub fn sealed(
        flags: Flags,
        vector: Vector,
        keys: &Keys,
        ciphertext: &[u8],
    ) -> Result<Self, Fault> {
        let plain = Self {
            flags,
            version: LAYOUT_VERSION,
            text: keys.text.seal,
            vector,
            proof: None,
        };
        flags.protection()?.map_or(Ok(plain.clone()), |algorithm| {
            let key = keys.for_header()?;
            let proof = Proof {
                algorithm,
                seal: key.seal,
                token: vec![0; algorithm.token_bytes()],
            };
            let unsigned = Self {
                proof: Some(proof.clone()),
                ..plain
            };
            let token = algorithm.token(key.secret, &[ciphertext, &unsigned.to_bytes()]);
            Ok(Self {
                proof: Some(Proof { token, ..proof }),
                ..unsigned
            })
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let choice = self.proof.as_ref().map_or(0, |proof| proof.algorithm as u8);
        let Flags {
            cipher,
            mode,
            algorithm,
        } = self.flags;
        let mut bytes = Vec::with_capacity(LONGEST_HEADER);
        bytes.extend([0, cipher, mode, algorithm, choice, self.version as u8]);
        bytes.extend(self.text.to_bytes());
        bytes.extend(self.proof.iter().flat_map(|proof| proof.seal.to_bytes()));
        bytes.extend(self.vector);
        bytes.extend(self.proof.iter().flat_map(|proof| &proof.token));
        bytes
    }

    pub fn read(bytes: &[u8]) -> Result<Self, Fault> {
        let parts = || {
            let (leading, rest) = bytes.split_first_chunk::<6>()?;
            let [_, cipher, mode, algorithm, choice, version] = *leading;
            let (text, rest) = rest.split_first_chunk::<{ Seal::BYTES }>()?;
            let algorithm_used = Algorithm::from_code(choice).filter(|_| choice > 0);
            let (seal, rest) = match algorithm_used {
                None => (None, rest),
                Some(_) => {
                    let (seal, rest) = rest.split_first_chunk::<{ Seal::BYTES }>()?;
                    (Some(Seal::from(seal)), rest)
                }
            };
            let (vector, token) = rest.split_first_chunk::<{ size_of::<Vector>() }>()?;
            let proof = algorithm_used.zip(seal).map(|(algorithm, seal)| Proof {
                algorithm,
                seal,
                token: token.to_vec(),
            });
            Some(Self {
                flags: Flags {
                    cipher,
                    mode,
                    algorithm,
                },
                version: version.into(),
                text: text.into(),
                vector: *vector,
                proof,
            })
        };
        parts().ok_or(Fault::genuine(ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH))
    }

    pub fn admit(
        &self,
        host: &impl Host,
        versions: &Versions,
        keys: &Keys,
        ciphertext: &[u8],
    ) -> Result<(), Fault> {
        self.flags.inspect(host, FLAGS_VERSION, FLAGS_VERSION)?;
        versions.admit_flags(host, FLAGS_VERSION)?;
        versions.admit_layout(host, self.flags, self.version)?;
        keys.text.seal.confirm(host, self.text.check)?;
        match Mode::from_code(self.flags.mode) {
            Some(Mode::Unauthenticated) => Ok(()),
            _ => self.authenticate(host, keys, ciphertext),
        }
    }

    fn authenticate(&self, host: &impl Host, keys: &Keys, ciphertext: &[u8]) -> Result<(), Fault> {
        let proof = self.proof.as_ref().ok_or_else(|| {
            host.report(Event::new(Severity::Alarm, c"MissingHeaderKCV"));
            Fault::genuine(ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH)
        })?;
        let key = keys.for_header()?;
        key.seal.confirm(host, proof.seal.check)?;
        let algorithm = self
            .flags
            .protection()?
            .filter(|algorithm| *algorithm == proof.algorithm)
            .ok_or_else(|| Fault::violated("a header is laid out for its algorithm"))?;
        let unsigned = Self {
            proof: Some(proof.blank()),
            ..self.clone()
        };
        let computed = algorithm.token(key.secret, &[ciphertext, &unsigned.to_bytes()]);
        match computed == proof.token {
            true => Ok(()),
            false => {
                let kind = c"BlobCipherVerifyEncryptBlobHeaderAuthTokenMismatch";
                let event = Event::new(Severity::Warning, kind)
                    .detail(c"HeaderFlagsVersion", i64::from(FLAGS_VERSION))
                    .detail(c"HeaderMode", i64::from(self.flags.cipher))
                    .detail(c"SingleAuthToken", &proof.token[..])
                    .detail(c"ComputedSingleAuthToken", &computed[..]);
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_HEADER_AUTHTOKEN_MISMATCH))
            }
        }
    }

    pub fn compare(
        &self,
        host: &impl Host,
        versions: &Versions,
        text: &Seal,
        header: &Seal,
        header_check: HeaderCheck,
        vector: &[u8],
    ) -> Result<(), Fault> {
        versions.admit_flags(host, FLAGS_VERSION)?;
        versions.admit_layout(host, self.flags, self.version)?;
        let persisted = self.proof.as_ref().map_or(Seal::EMPTY, |proof| proof.seal);
        let mismatch = |event: Event, code| {
            host.report(event);
            Err(Fault::genuine(code))
        };
        let is_authenticated = Mode::from_code(self.flags.mode) != Some(Mode::Unauthenticated);
        match is_authenticated && header.details != persisted.details {
            false => Ok(()),
            true => mismatch(
                Event::error(c"ValidateEncryptHeaderMismatch")
                    .detail(c"HeaderDomainId", header.details.domain.0)
                    .detail(c"PersistedHeaderDomainId", persisted.details.domain.0)
                    .detail(c"HeaderBaseCipherId", header.details.key.0.to_string())
                    .detail(
                        c"ExpectedHeaderBaseCipherId",
                        persisted.details.key.0.to_string(),
                    )
                    .detail(c"HeaderSalt", header.details.salt.0.to_string())
                    .detail(c"ExpectedHeaderSalt", persisted.details.salt.0.to_string()),
                ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH,
            ),
        }?;
        match text.details == self.text.details {
            true => Ok(()),
            false => mismatch(
                Event::error(c"ValidateEncryptHeaderMismatch")
                    .detail(c"TextDomainId", text.details.domain.0)
                    .detail(c"PersistedTextDomainId", self.text.details.domain.0)
                    .detail(c"TextBaseCipherId", text.details.key.0.to_string())
                    .detail(
                        c"PersistedTextBaseCipherId",
                        self.text.details.domain.0.to_string(),
                    )
                    .detail(c"TextSalt", text.details.salt.0.to_string())
                    .detail(c"PersistedTextSalt", self.text.details.salt.0.to_string()),
                ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH,
            ),
        }?;
        match vector.starts_with(&self.vector) {
            true => Ok(()),
            false => mismatch(
                Event::error(c"EncryptionHeaderIVMismatch")
                    .detail(c"IVChecksum", xxh3_64(vector).to_string())
                    .detail(c"ExpectedIVChecksum", xxh3_64(&self.vector).to_string()),
                ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH,
            ),
        }?;
        let differing = |kind| {
            Event::error(kind)
                .detail(c"Persisted", self.text.check.0 as usize)
                .detail(c"Expected", text.check.0 as usize)
        };
        match text.check == self.text.check {
            true => Ok(()),
            false => mismatch(
                differing(c"EncryptionHeadeTextKCVMismatch"),
                ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH,
            ),
        }?;
        match (&self.proof, header_check) {
            (None, _) => Ok(()),
            (Some(_), HeaderCheck::Absent) => mismatch(
                Event::error(c"EncryptionHeadeMissingHeaderKCV"),
                ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH,
            ),
            (Some(proof), HeaderCheck::Given) if proof.seal.check == header.check => Ok(()),
            (Some(_), HeaderCheck::Given) => mismatch(
                differing(c"EncryptionHeadeTextKCVMismatch"),
                ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH,
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderCheck {
    Given,
    Absent,
}
