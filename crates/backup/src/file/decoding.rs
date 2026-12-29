use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation, Setting},
};

use crate::{
    database::Row,
    file::{
        blob_mishap::strike,
        depot::{
            Block, Depot, Encryption, Persistence, Registry, Shop, Source, SourceOf, Tenancy,
            Tenants,
        },
        encrypted::{self, DEFAULT_DOMAIN, Domains, SYSTEM_DOMAIN, TENANT_BYTES, Trust},
    },
    restore::block::{self, BAD_PADDING, BAD_READ, Texts, UNSUPPORTED},
    trace::{blame, unsigned},
};

const PLAIN: u32 = 1001;
const HEADER_DOMAIN: i64 = -3;
const TENANT_NOT_FOUND: Fault = Fault::genuine(ErrorCode(2131));
const KEY_NOT_FOUND: ErrorCode = ErrorCode(2702);
const KEY_FETCH_FAILED: ErrorCode = ErrorCode(2707);
const SYSTEM: u8 = 0xff;
const NO_TENANT: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inspection {
    Trusting,
    Verifying,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedBlock {
    pub options: Bytes,
    pub header: Bytes,
    pub payload: Bytes,
}

pub trait Unsealer: 'static {
    fn domain(&self, sealed: &SealedBlock) -> Result<i64, Fault>;
    fn unseal(&self, sealed: SealedBlock) -> Operation<Bytes>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    pub fault: Fault,
    pub offset: usize,
    pub domain: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seal {
    Plain,
    Under(i64),
}

pub struct RangeDecoder<'a, V, T> {
    pub unsealer: &'a V,
    pub domains: &'a Domains<T>,
    pub inspection: Inspection,
    pub lost: &'a dyn Fn(i64),
}

impl<V: Unsealer, T: Tenants> RangeDecoder<'_, V, T> {
    pub async fn decode(&self, block: Bytes) -> Result<Vec<Row>, Failure> {
        let mut texts = Texts::new(block);
        let mut domain = None;
        self.rows(&mut texts, &mut domain)
            .await
            .map_err(|fault| Failure {
                fault,
                offset: texts.offset(),
                domain,
            })
    }

    async fn rows(
        &self,
        texts: &mut Texts,
        sealed_under: &mut Option<i64>,
    ) -> Result<Vec<Row>, Fault> {
        match (texts.little_u32()?, self.domains.encryption) {
            (encrypted::VERSION, _) => {
                let options = texts.big_text()?;
                let length = texts.little_u32()?;
                let header = texts.take(length as usize)?;
                let sealed = SealedBlock {
                    options,
                    header,
                    payload: texts.rest(),
                };
                let domain = self.unsealer.domain(&sealed)?;
                *sealed_under = Some(domain);
                self.require_tenant(domain).await?;
                *texts = Texts::new(self.unsealer.unseal(sealed).await?);
                self.read(texts, Seal::Under(domain)).await
            }
            (PLAIN, Encryption::Off) => self.read(texts, Seal::Plain).await,
            (_, Encryption::Off) => Err(UNSUPPORTED),
            _ => Err(Fault::violated(
                "an encrypted cluster restores sealed blocks",
            )),
        }
    }

    async fn require_tenant(&self, domain: i64) -> Result<(), Fault> {
        match (domain, &self.domains.tenants) {
            (SYSTEM_DOMAIN | HEADER_DOMAIN | DEFAULT_DOMAIN, _) | (_, None) => Ok(()),
            (tenant, Some(tenants)) => tenants.knows(tenant).await?.ok_or(TENANT_NOT_FOUND),
        }
    }

    async fn read(&self, texts: &mut Texts, seal: Seal) -> Result<Vec<Row>, Fault> {
        let begin = texts.big_text()?;
        let mut rows = vec![bare(begin.clone())];
        let mut watch = Watch::new(begin);
        let mut progress = Progress::Reading;
        while progress == Progress::Reading {
            let key = texts.big_text()?;
            if let (Seal::Under(domain), Inspection::Verifying) = (seal, self.inspection) {
                watch.advance(self.domains, domain, &key).await?;
            }
            match texts.is_padding() {
                true => {
                    rows.push(bare(key));
                    progress = Progress::Ended;
                }
                false => {
                    let value = texts.big_text()?;
                    let tenant = self.missing_tenant(&key).await?;
                    progress = match texts.is_padding() {
                        true => Progress::Ended,
                        false => Progress::Reading,
                    };
                    match (tenant, progress) {
                        (Some(tenant), Progress::Reading) => (self.lost)(tenant),
                        _ => rows.push(Row { key, value }),
                    }
                }
            }
        }
        match texts.is_only_padding() {
            true => Ok(rows),
            false => Err(BAD_PADDING),
        }
    }

    async fn missing_tenant(&self, key: &[u8]) -> Result<Option<i64>, Fault> {
        match (&self.domains.tenants, key) {
            (None, _) | (_, [SYSTEM, ..]) => Ok(None),
            (Some(tenants), key) => {
                let tenant = key
                    .first_chunk::<TENANT_BYTES>()
                    .map_or(NO_TENANT, |prefix| i64::from_be_bytes(*prefix));
                let known = tenants.knows(tenant).await?;
                Ok(known.is_none().then_some(tenant))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Reading,
    Ended,
}

fn bare(key: Bytes) -> Row {
    Row {
        key,
        value: Bytes::new(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crossing {
    Ahead,
    Behind,
}

struct Watch {
    key: Bytes,
    domain: Option<i64>,
    crossing: Crossing,
}

impl Watch {
    fn new(key: Bytes) -> Self {
        Self {
            key,
            domain: None,
            crossing: Crossing::Ahead,
        }
    }

    async fn advance<T: Tenants>(
        &mut self,
        domains: &Domains<T>,
        sealed_under: i64,
        key: &Bytes,
    ) -> Result<(), Fault> {
        let previous = match self.domain {
            Some(domain) => domain,
            None => domains.of(&self.key, Trust::Prefix).await?,
        };
        let current = domains.of(key, Trust::Prefix).await?;
        let crosses = !key.is_empty() && !self.key.is_empty() && previous != current;
        self.crossing = match (crosses, self.crossing) {
            (false, crossing) => Ok(crossing),
            (true, Crossing::Behind) => Err(Fault::violated(
                "a sealed block crosses into one domain at most",
            )),
            (true, Crossing::Ahead) => {
                require_truncated(domains, current, key).await?;
                Ok(Crossing::Behind)
            }
        }?;
        let owned = sealed_under == DEFAULT_DOMAIN || self.key.is_empty();
        self.key = key.clone();
        self.domain = Some(current);
        match owned || previous == sealed_under {
            true => Ok(()),
            false => Err(Fault::violated("a key is sealed under its own domain")),
        }
    }
}

async fn require_truncated<T: Tenants>(
    domains: &Domains<T>,
    domain: i64,
    key: &[u8],
) -> Result<(), Fault> {
    match (domain, key.len(), &domains.tenants) {
        (SYSTEM_DOMAIN | DEFAULT_DOMAIN, _, _) | (_, TENANT_BYTES, _) => Ok(()),
        (_, _, None) => Err(Fault::violated("a tenant's block is read with its tenants")),
        (tenant, _, Some(tenants)) => match tenants.knows(tenant).await? {
            None => Ok(()),
            Some(()) => Err(Fault::violated("a block ends at a bare tenant prefix")),
        },
    }
}

pub async fn read_whole(
    source: &impl Source,
    block: Block,
    persistence: Persistence,
) -> Result<Bytes, Fault> {
    let contents = source.read(block, persistence).await?;
    match contents.len() as i64 == block.bytes {
        true => Ok(contents),
        false => Err(BAD_READ),
    }
}

pub async fn read_shaky(
    host: &impl Host,
    source: &impl Source,
    block: Block,
) -> Result<Bytes, Fault> {
    let contents = read_whole(source, block, Persistence::Abandonable).await?;
    strike(host)?;
    Ok(contents)
}

pub async fn read_ranges<D, R: Registry<D>>(
    host: &impl Host,
    registry: &R,
    database: &D,
    source: &impl Source,
    block: Block,
) -> Result<Vec<Row>, Fault> {
    let contents = read_whole(source, block, Persistence::Uninterrupted).await?;
    strike(host)?;
    let configuration = registry.configuration(database).await?;
    let tenants = match configuration.tenancy {
        Tenancy::Required => Some(registry.tenants(database).await?),
        _ => None,
    };
    let decoder = RangeDecoder {
        unsealer: &registry.vault(database),
        domains: &Domains {
            encryption: configuration.encryption,
            tenants,
        },
        inspection: match host.setting() {
            Setting::Simulated => Inspection::Verifying,
            _ => Inspection::Trusting,
        },
        lost: &|tenant| {
            host.report(
                unsigned(Severity::Alarm, c"SnapshotRestoreTenantNotFound")
                    .detail(c"TenantId", tenant),
            );
        },
    };
    decoder.decode(contents).await.map_err(|failure| {
        let kind = match failure.fault.code {
            KEY_NOT_FOUND | KEY_FETCH_FAILED => Some(c"SnapshotRestoreEncryptKeyFetchFailed"),
            code if code == TENANT_NOT_FOUND.code => {
                Some(c"EncryptedSnapshotRestoreTenantNotFound")
            }
            _ => None,
        };
        if let (Some(kind), Some(domain)) = (kind, failure.domain) {
            host.report(unsigned(Severity::Alarm, kind).detail(c"TenantId", domain));
        }
        blame(
            host,
            unsigned(Severity::Warning, c"FileRestoreDecodeRangeFileBlockFailed")
                .detail(c"Filename", source.name())
                .detail(c"BlockOffset", block.offset)
                .detail(c"BlockLen", block.bytes)
                .detail(c"ErrorRelativeOffset", failure.offset)
                .detail(c"ErrorAbsoluteOffset", failure.offset as i64 + block.offset),
            failure.fault,
        );
        failure.fault
    })
}

pub async fn read_logs<D: Depot>(
    shop: &Shop<D>,
    source: &SourceOf<D>,
    block: Block,
) -> Result<Vec<Row>, Fault> {
    let contents = read_whole(source, block, Persistence::Abandonable).await?;
    block::legacy(contents)
        .map(|entries| {
            entries
                .into_iter()
                .map(|entry| Row {
                    key: entry.key,
                    value: entry.value,
                })
                .collect()
        })
        .map_err(|damage| {
            blame(
                shop.host(),
                unsigned(Severity::Warning, c"FileRestoreCorruptLogFileBlock")
                    .detail(c"Filename", source.name())
                    .detail(c"BlockOffset", block.offset)
                    .detail(c"BlockLen", block.bytes),
                damage.fault,
            );
            damage.fault
        })
}
