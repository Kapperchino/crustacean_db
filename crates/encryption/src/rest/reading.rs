use std::{ffi::CStr, fmt};

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
};

use crate::{
    fault::{
        HTTP_REQUEST_FAILED, KEY_TOO_LONG, KEYS_FETCH_FAILED, MALFORMED_RESPONSE, OPERATION_FAILED,
    },
    json::{Json, Kind},
    key::{CheckValue, CipherKey, DomainId, Grant, KeyAddress, KeyId, Redacted},
    metadata::Metadata,
    rest::urls::KmsUrl,
};

pub mod tag {
    pub const VERSION: &str = "version";
    pub const KEY_DETAILS: &str = "cipher_key_details";
    pub const KEY_ID: &str = "base_cipher_id";
    pub const KEY: &str = "base_cipher";
    pub const KEY_DOMAIN: &str = "encrypt_domain_id";
    pub const METADATA_DETAILS: &str = "blob_metadata_details";
    pub const METADATA_DOMAIN: &str = "domain_id";
    pub const METADATA_BASE: &str = "base_location";
    pub const METADATA_PARTITIONS: &str = "partitions";
    pub const REFRESH_AFTER: &str = "refresh_after_sec";
    pub const EXPIRE_AFTER: &str = "expire_after_sec";
    pub const TOKENS: &str = "validation_tokens";
    pub const TOKEN_NAME: &str = "token_name";
    pub const TOKEN_VALUE: &str = "token_value";
    pub const REFRESH_URLS: &str = "refresh_kms_urls";
    pub const URLS: &str = "kms_urls";
    pub const TRACE: &str = "debug_uid";
    pub const ERROR: &str = "error";
    pub const ERROR_MESSAGE: &str = "err_msg";
    pub const ERROR_CODE: &str = "err_code";
}

const SUCCESS: i64 = 200;
const NO_VERSION: i32 = 0;

#[derive(Clone, PartialEq, Eq)]
pub struct Response {
    pub status: i64,
    pub content: Vec<u8>,
}

impl fmt::Debug for Response {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Response")
            .field("status", &self.status)
            .field("content", &Redacted::from(self.content.as_slice()))
            .finish()
    }
}

impl Response {
    pub fn accepted(&self) -> Result<&[u8], Fault> {
        match self.status {
            SUCCESS => Ok(&self.content),
            _ => Err(HTTP_REQUEST_FAILED),
        }
    }
}

#[derive(Clone, Copy)]
enum Subject {
    Keys,
    Metadata,
}

impl Subject {
    fn missing(self) -> Event {
        match self {
            Self::Keys => unreadable_keys("MissingCipherKeyDetails"),
            Self::Metadata => warning(c"ParseBlobMetadataResponseFailureMissingDetails"),
        }
    }

    fn shapeless(self, detail: &Json) -> Event {
        let described = |kind| warning(kind).detail(c"CipherDetailType", detail.kind());
        match self {
            Self::Keys => described(c"RESTParseEncryptCipherResponseFailed")
                .detail(c"Reason", "EncryptKeyDetailsNotObject"),
            Self::Metadata => described(c"ParseBlobMetadataResponseFailureDetailsNotObject"),
        }
    }

    fn malformed(self, detail: &Json) -> Event {
        let present = |name| i64::from(detail.member(name).is_some());
        match self {
            Self::Keys => unreadable_keys("MalformedKeyDetail")
                .detail(c"BaseCipherIdPresent", present(tag::KEY_ID))
                .detail(c"BaseCipherPresent", present(tag::KEY))
                .detail(c"EncryptDomainIdPresent", present(tag::KEY_DOMAIN)),
            Self::Metadata => warning(c"ParseBlobMetadataResponseMalformedDetail")
                .detail(c"DomainIdPresent", present(tag::METADATA_DOMAIN))
                .detail(c"BaseLocationPresent", present(tag::METADATA_BASE))
                .detail(c"PartitionsPresent", present(tag::METADATA_PARTITIONS)),
        }
    }
}

fn unreadable_keys(reason: &'static str) -> Event {
    warning(c"RESTParseEncryptCipherResponseFailed").detail(c"Reason", reason)
}

#[derive(Debug)]
pub struct Complaint {
    pub fault: Fault,
    pub event: Option<Event>,
}

impl Complaint {
    fn new(fault: Fault, event: Event) -> Self {
        Self {
            fault,
            event: Some(event),
        }
    }
}

impl From<Fault> for Complaint {
    fn from(fault: Fault) -> Self {
        Self { fault, event: None }
    }
}

fn alarm(kind: &'static CStr) -> Event {
    Event::new(Severity::Alarm, kind)
}

fn warning(kind: &'static CStr) -> Event {
    Event::new(Severity::Warning, kind)
}

#[derive(Debug, PartialEq, Eq)]
pub enum UrlListing {
    Absent,
    Complete(Vec<KmsUrl>),
    Broken { urls: Vec<KmsUrl>, culprit: Kind },
}

pub struct Document(Json);

impl Document {
    pub fn open(content: &[u8], newest_version: i32) -> Result<Self, Complaint> {
        let root = Json::try_from(content).unwrap_or(Json::Null);
        let version: i32 = root
            .member(tag::VERSION)
            .and_then(Json::as_integer)
            .ok_or_else(|| {
                Complaint::new(MALFORMED_RESPONSE, alarm(c"RESTKMSResponseMissingVersion"))
            })?;
        let error = root
            .member(tag::ERROR)
            .filter(|error| **error != Json::Null);
        match (version, error) {
            (NO_VERSION, _) => Err(unsupported(version, newest_version)),
            _ if version > newest_version => Err(unsupported(version, newest_version)),
            (_, Some(error)) => Err(refusal(error)),
            (_, None) => Ok(Self(root)),
        }
    }

    pub fn grants(
        &self,
        longest_key: usize,
        check: impl Fn(&[u8]) -> Result<CheckValue, Fault>,
    ) -> Result<impl Iterator<Item = Result<Grant, Complaint>>, Complaint> {
        let details = self.details(tag::KEY_DETAILS, Subject::Keys)?;
        Ok(details
            .iter()
            .map(move |detail| grant(&Detail::new(detail, Subject::Keys)?, longest_key, &check)))
    }

    pub fn metadata(&self, now: f64) -> Result<Vec<Metadata>, Complaint> {
        self.details(tag::METADATA_DETAILS, Subject::Metadata)?
            .iter()
            .map(|detail| metadata(&Detail::new(detail, Subject::Metadata)?, now))
            .collect()
    }

    pub fn urls(&self) -> UrlListing {
        match self.0.member(tag::URLS) {
            None | Some(Json::Null) => UrlListing::Absent,
            Some(listing) => {
                let items = listing.as_array().unwrap_or(std::slice::from_ref(listing));
                let urls: Vec<KmsUrl> = items
                    .iter()
                    .map_while(Json::as_text)
                    .map(|address| KmsUrl::new(Bytes::copy_from_slice(address)))
                    .collect();
                match items.get(urls.len()).map(Json::kind) {
                    None => UrlListing::Complete(urls),
                    Some(culprit) => UrlListing::Broken { urls, culprit },
                }
            }
        }
    }

    fn details(&self, name: &str, subject: Subject) -> Result<&[Json], Complaint> {
        self.0
            .member(name)
            .and_then(Json::as_array)
            .ok_or_else(|| Complaint::new(MALFORMED_RESPONSE, subject.missing()))
    }
}

struct Detail<'a> {
    json: &'a Json,
    subject: Subject,
}

impl<'a> Detail<'a> {
    fn new(json: &'a Json, subject: Subject) -> Result<Self, Complaint> {
        match json.kind() {
            Kind::Object => Ok(Self { json, subject }),
            _ => Err(Complaint::new(MALFORMED_RESPONSE, subject.shapeless(json))),
        }
    }

    fn malformed(&self) -> Complaint {
        Complaint::new(MALFORMED_RESPONSE, self.subject.malformed(self.json))
    }

    fn mistyped(&self, name: &'static str) -> Complaint {
        let event = self.subject.malformed(self.json);
        Complaint::new(MALFORMED_RESPONSE, event.detail(c"MistypedField", name))
    }

    fn text(&self, name: &'static str) -> Result<Option<&'a [u8]>, Complaint> {
        self.json
            .member(name)
            .map(|text| text.as_text().ok_or_else(|| self.mistyped(name)))
            .transpose()
    }

    fn required<T: TryFrom<i128>>(&self, name: &'static str) -> Result<T, Complaint> {
        self.optional(name)?.ok_or_else(|| self.malformed())
    }

    fn optional<T: TryFrom<i128>>(&self, name: &'static str) -> Result<Option<T>, Complaint> {
        self.json
            .member(name)
            .map(|value| value.as_integer().ok_or_else(|| self.mistyped(name)))
            .transpose()
    }

    fn positive(&self, name: &'static str) -> Result<Option<i64>, Complaint> {
        self.optional(name)
            .map(|seconds| seconds.filter(|seconds| *seconds > 0))
    }
}

fn unsupported(version: i32, newest: i32) -> Complaint {
    Complaint::new(
        MALFORMED_RESPONSE,
        alarm(c"RESTKMSResponseInvalidVersion")
            .detail(c"Version", i64::from(version))
            .detail(c"MaxSupportedVersion", i64::from(newest)),
    )
}

fn refusal(error: &Json) -> Complaint {
    let text = |name| {
        let text = error.member(name).and_then(Json::as_text);
        String::from_utf8_lossy(text.unwrap_or_default()).into_owned()
    };
    let [message, code] = [tag::ERROR_MESSAGE, tag::ERROR_CODE].map(text);
    let event = match message.is_empty() && code.is_empty() {
        true => Event::info(c"RESTKMSErrorResponseEmptyDetails"),
        false => Event::info(c"RESTKMSErrorResponse")
            .detail(c"ErrorMsg", message)
            .detail(c"ErrorCode", code),
    };
    Complaint::new(KEYS_FETCH_FAILED, event)
}

fn grant(
    detail: &Detail,
    longest_key: usize,
    check: &impl Fn(&[u8]) -> Result<CheckValue, Fault>,
) -> Result<Grant, Complaint> {
    let secret = detail.text(tag::KEY)?.ok_or_else(|| detail.malformed())?;
    let address = KeyAddress {
        domain: DomainId(detail.required(tag::KEY_DOMAIN)?),
        key: KeyId(detail.required(tag::KEY_ID)?),
    };
    match secret.len() > longest_key {
        true => Err(Complaint::new(
            KEY_TOO_LONG,
            alarm(c"RESTKmsConnectorMaxBaseCipherKeyLimit")
                .by(Reporter::Nobody)
                .detail(c"MaxAllowed", longest_key)
                .detail(c"BaseCipherLen", secret.len()),
        )),
        false => Ok(Grant {
            key: CipherKey {
                address,
                secret: Bytes::copy_from_slice(secret),
                check: check(secret)?,
            },
            refresh_after: detail.positive(tag::REFRESH_AFTER)?,
            expire_after: detail.optional(tag::EXPIRE_AFTER)?,
        }),
    }
}

fn metadata(detail: &Detail, now: f64) -> Result<Metadata, Complaint> {
    let domain = DomainId(detail.required(tag::METADATA_DOMAIN)?);
    let base = detail.text(tag::METADATA_BASE)?;
    let partitions = detail
        .json
        .member(tag::METADATA_PARTITIONS)
        .map(|listing| partitions(detail, listing))
        .transpose()?;
    let moment = |seconds: Option<i64>| seconds.map_or(f64::MAX, |seconds| now + seconds as f64);
    match (base, partitions) {
        (None, None) => Err(detail.malformed()),
        (base, partitions) => Ok(Metadata {
            domain,
            base: base.map(Bytes::copy_from_slice),
            partitions: partitions.unwrap_or_default(),
            refresh_at: moment(detail.positive(tag::REFRESH_AFTER)?),
            expire_at: moment(detail.optional(tag::EXPIRE_AFTER)?),
        }),
    }
}

fn partitions(detail: &Detail, listing: &Json) -> Result<Vec<Bytes>, Complaint> {
    listing
        .as_array()
        .ok_or_else(|| detail.mistyped(tag::METADATA_PARTITIONS))?
        .iter()
        .map(|partition| {
            partition
                .as_text()
                .map(Bytes::copy_from_slice)
                .ok_or_else(|| {
                    let event = Event::info(c"ParseBlobMetadataResponseFailurePartitionNotString")
                        .detail(c"PartitionType", partition.kind());
                    Complaint::new(OPERATION_FAILED, event)
                })
        })
        .collect()
}
