use bytes::Bytes;
use crustacean_backup::file::{
    decoding::{SealedBlock, Unsealer},
    encrypted::{CipherKeys, Frame, Freshness, Sealed, VECTOR_BYTES, Vault},
};
use crustacean_cipher::header::{COUNTER_MODE, Flags, header_bytes};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::key::DomainId;
use crustacean_native_database::{
    ciphers::{CipherOf, Ring, SealedText, Usage, domain_of},
    database::NativeDatabase,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::settings::SealOptions,
    packet::{decode, encode},
};
use futures::FutureExt;

const FORMAT: u64 = 0x0FDB_00B0_7200_0000;
const FORMAT_BYTES: usize = 8;
const FLAGS_VERSION: i32 = 1;
const LAYOUT_VERSION: i32 = 1;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
const FORMER_HEADER: Fault = Fault::genuine(ErrorCode::NOT_IMPLEMENTED);

#[derive(Clone)]
pub struct NativeVault(pub NativeDatabase);

fn options() -> Bytes {
    let options = encode(&SealOptions {
        configurable: Flag::On,
    });
    [&FORMAT.to_le_bytes()[..], &options.finish()]
        .concat()
        .into()
}

impl NativeVault {
    fn ring(&self) -> Ring<NativeDatabase> {
        Ring::new(self.0.clone(), Usage::Backup)
    }

    fn admit(&self, options: &Bytes) -> Result<(), Fault> {
        let told = options.get(FORMAT_BYTES..).ok_or(UNREADABLE)?;
        let told: SealOptions = decode(Bytes::copy_from_slice(told)).map_err(|_| UNREADABLE)?;
        match told.configurable {
            Flag::On => Ok(()),
            Flag::Off => {
                let event = Event::error(c"BackupFileHeaderRefused").unnamed();
                self.0.host().report(event.because(FORMER_HEADER).detail(
                    c"Reason",
                    "the file was sealed with the header format from before configurable encryption",
                ));
                Err(FORMER_HEADER)
            }
        }
    }
}

impl Vault for NativeVault {
    type Key = CipherOf;

    fn latest(&self, domain: i64) -> Operation<CipherKeys<CipherOf>> {
        let ring = self.ring();
        async move {
            let wanted = [DomainId(domain), DomainId::HEADER];
            let keys = ring.latest(&wanted).await?;
            let key = |domain: DomainId| {
                let mut keys = keys.iter();
                let found = keys.find(|key| key.domain() == domain).cloned();
                found.ok_or_else(|| Fault::violated("a wanted key is found or missed aloud"))
            };
            Ok(CipherKeys {
                text: key(wanted[0])?,
                header: key(wanted[1])?,
            })
        }
        .boxed_local()
    }

    fn freshness(&self, key: &CipherOf) -> Freshness {
        match key.is_fresh(self.0.host().timer() as i64) {
            true => Freshness::Fresh,
            false => Freshness::Stale,
        }
    }

    fn domain(&self, key: &CipherOf) -> i64 {
        key.domain().0
    }

    fn vector(&self) -> [u8; VECTOR_BYTES] {
        fastrand::u128(..).to_le_bytes()
    }

    fn frame(&self) -> Frame {
        let flags = Flags {
            cipher: COUNTER_MODE,
            mode: 0,
            algorithm: 0,
        };
        let bytes = header_bytes(self.0.host(), FLAGS_VERSION, LAYOUT_VERSION, flags);
        Frame {
            options: options(),
            header_bytes: bytes.unwrap_or_default(),
        }
    }

    fn seal(
        &self,
        keys: &CipherKeys<CipherOf>,
        vector: &[u8; VECTOR_BYTES],
        payload: &[u8],
    ) -> Result<Sealed, Fault> {
        let SealedText { header, contents } = keys.text.seal_with(*vector, payload)?;
        Ok(Sealed {
            header: header.into(),
            payload: contents.into(),
        })
    }
}

impl Unsealer for NativeVault {
    fn domain(&self, sealed: &SealedBlock) -> Result<i64, Fault> {
        self.admit(&sealed.options)?;
        domain_of(&sealed.header).map(|domain| domain.0)
    }

    fn unseal(&self, sealed: SealedBlock) -> Operation<Bytes> {
        let (admitted, ring) = (self.admit(&sealed.options), self.ring());
        async move {
            admitted?;
            let opened = ring.opened(&sealed.header, &sealed.payload).await?;
            Ok(opened.into())
        }
        .boxed_local()
    }
}
