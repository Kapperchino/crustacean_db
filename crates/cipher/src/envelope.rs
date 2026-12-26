use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    digest::TOKEN_BYTES,
    header::{Flags, Mode},
    key::{Keys, Seal},
    stream::Vector,
};

pub const ENVELOPE_BYTES: usize = 112;

const VERSION: i32 = 1;
const TEXT: usize = 8;
const HEADER: usize = TEXT + Seal::BYTES;
const VECTOR: usize = HEADER + Seal::BYTES;
const TOKEN: usize = VECTOR + size_of::<Vector>();

pub type EnvelopeBytes = [u8; ENVELOPE_BYTES];

pub struct Envelope(EnvelopeBytes);

impl From<EnvelopeBytes> for Envelope {
    fn from(bytes: EnvelopeBytes) -> Self {
        Self(bytes)
    }
}

impl From<Envelope> for EnvelopeBytes {
    fn from(envelope: Envelope) -> Self {
        envelope.0
    }
}

impl Envelope {
    pub fn sealed(
        flags: Flags,
        vector: Vector,
        keys: &Keys,
        ciphertext: &[u8],
    ) -> Result<Self, Fault> {
        let protection = flags.protection()?;
        let header = protection.map(|_| keys.for_header()).transpose()?;
        let Flags {
            cipher,
            mode,
            algorithm,
        } = flags;
        let leading = [ENVELOPE_BYTES as u8, VERSION as u8, cipher, mode, algorithm];
        let mut bytes = [0; ENVELOPE_BYTES];
        bytes[..leading.len()].copy_from_slice(&leading);
        bytes[TEXT..HEADER].copy_from_slice(&keys.text.seal.to_bytes());
        let seal = header.map_or(Seal::EMPTY, |key| key.seal);
        bytes[HEADER..VECTOR].copy_from_slice(&seal.to_bytes());
        bytes[VECTOR..TOKEN].copy_from_slice(&vector);
        let token = protection
            .zip(header)
            .map(|(algorithm, key)| algorithm.token(key.secret, &[ciphertext, &bytes]));
        token.iter().for_each(|token| {
            bytes[TOKEN..TOKEN + token.len()].copy_from_slice(token);
        });
        Ok(Self(bytes))
    }

    fn flags(&self) -> Flags {
        Flags {
            cipher: self.0[2],
            mode: self.0[3],
            algorithm: self.0[4],
        }
    }

    fn seal(&self, start: usize) -> Seal {
        let mut bytes = [0; Seal::BYTES];
        bytes.copy_from_slice(&self.0[start..start + Seal::BYTES]);
        Seal::from(&bytes)
    }

    pub fn inspect(&self, host: &impl Host, keys: &Keys) -> Result<(), Fault> {
        let flags = self.flags();
        flags.inspect(host, i32::from(self.0[1]), VERSION)?;
        keys.text.seal.confirm(host, self.seal(TEXT).check)?;
        match Mode::from_code(flags.mode) {
            Some(Mode::Unauthenticated) => Ok(()),
            _ => keys
                .for_header()?
                .seal
                .confirm(host, self.seal(HEADER).check),
        }
    }

    pub fn authenticate(
        &self,
        host: &impl Host,
        keys: &Keys,
        ciphertext: &[u8],
    ) -> Result<(), Fault> {
        let key = keys.for_header()?;
        let algorithm = self
            .flags()
            .protection()?
            .ok_or_else(|| Fault::violated("an authenticated header has an algorithm"))?;
        let mut unsigned = self.0;
        unsigned[TOKEN..].fill(0);
        let computed = algorithm.token(key.secret, &[ciphertext, &unsigned]);
        match self.0[TOKEN..].starts_with(&computed) {
            true => Ok(()),
            false => {
                let mut whole = [0; TOKEN_BYTES];
                whole[..computed.len()].copy_from_slice(&computed);
                let kind = c"BlobCipherVerifyEncryptBlobHeaderAuthTokenMismatch";
                let event = Event::new(Severity::Warning, kind)
                    .detail(c"HeaderVersion", i64::from(self.0[1]))
                    .detail(c"HeaderMode", i64::from(self.flags().cipher))
                    .detail(c"SingleAuthToken", &self.0[TOKEN..])
                    .detail(c"ComputedSingleAuthToken", &whole[..]);
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_HEADER_AUTHTOKEN_MISMATCH))
            }
        }
    }
}
