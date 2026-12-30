use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Reporter, Severity, Value},
    fault::Fault,
    host::{Host, Operation},
};
use futures::future::{Either, select};

use crate::{
    fault::{
        FILE_TOO_LARGE, INVALID_KMS_CONFIG, KEYS_FETCH_FAILED, NOT_IMPLEMENTED, OPERATION_FAILED,
        Setback, VALUE_TOO_LARGE, Verdict,
    },
    inquiry::{Inquiry, KmsRequest, Reply, UniqueId, WantedKey},
    json::Json,
    key::{CheckValue, CipherKey, DomainId, Grant},
    metadata::Metadata,
    rest::{
        letter::{Letter, Question, UrlRefresh},
        reading::{Complaint, Document, Response, UrlListing},
        tokens::{Token, TokenFile, Tokens},
        urls::{KmsUrl, ListedUrl, UrlPool, without_trailing},
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sourcing {
    Files,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Renewal {
    Never,
    Every(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineEnding {
    Kept,
    Stripped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Verbosity {
    Quiet,
    Info,
    Debug,
    Verbose,
}

impl From<i32> for Verbosity {
    fn from(level: i32) -> Self {
        match level {
            ..=0 => Self::Quiet,
            1 => Self::Info,
            2 => Self::Debug,
            3.. => Self::Verbose,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Policy {
    pub sourcing: Sourcing,
    pub urls_file: Bytes,
    pub tokens: Bytes,
    pub token_limit: i64,
    pub tokens_limit: i64,
    pub line_ending: LineEnding,
    pub renewal: Renewal,
    pub key_version: i32,
    pub newest_key_version: i32,
    pub metadata_version: i32,
    pub newest_metadata_version: i32,
    pub longest_key: usize,
    pub known_keys_endpoint: Bytes,
    pub latest_keys_endpoint: Bytes,
    pub metadata_endpoint: Bytes,
}

pub trait TextFile {
    fn size(&self) -> Operation<i64>;
    fn read(&self, bytes: i64) -> Operation<Vec<u8>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

pub trait Outside: 'static {
    type File: TextFile;

    fn next_request(&self) -> Operation<KmsRequest>;
    fn policy(&self) -> Policy;
    fn verbosity(&self) -> Verbosity;
    fn presence(&self, path: &[u8]) -> Presence;
    fn open(&self, path: &[u8]) -> Operation<Self::File>;
    fn post(&self, url: &[u8], body: &[u8]) -> Operation<Response>;
    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault>;
    fn unique_id(&self) -> UniqueId;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Cached,
    Rediscovered,
}

#[derive(Clone, Copy)]
struct Call<'a> {
    pass: Pass,
    id: UniqueId,
    endpoint: &'a [u8],
    body: &'a [u8],
}

impl From<Pass> for Value {
    fn from(pass: Pass) -> Self {
        Self::Number(match pass {
            Pass::Cached => 1,
            Pass::Rediscovered => 2,
        })
    }
}

enum Attempt<T> {
    Answered(T),
    Misread,
    Refused,
    Unreachable(Fault),
}

pub struct RestConnector<H, O> {
    host: H,
    outside: O,
    urls: RefCell<UrlPool>,
    tokens: RefCell<Tokens>,
    renewed: Cell<f64>,
}

impl<H: Host, O: Outside> RestConnector<H, O> {
    pub fn new(host: H, outside: O) -> Rc<Self> {
        Rc::new(Self {
            host,
            outside,
            urls: RefCell::default(),
            tokens: RefCell::default(),
            renewed: Cell::new(0.0),
        })
    }

    pub fn urls(&self) -> Vec<KmsUrl> {
        self.urls.borrow().as_slice().to_vec()
    }

    pub fn forget_urls(&self) {
        self.urls.borrow_mut().drain();
    }

    pub fn tokens(&self) -> Tokens {
        self.tokens.borrow().clone()
    }

    pub async fn serve(self: Rc<Self>) -> Result<(), Fault> {
        self.host.report(Event::info(c"RESTKmsConnectorInit"));
        self.discover().await?;
        self.procure_tokens().await?;
        let lookups = Crew::default();
        let mut trouble = lookups.failure();
        loop {
            let request = match select(self.outside.next_request(), &mut trouble).await {
                Either::Left((request, _)) => request?,
                Either::Right((trouble, _)) => {
                    trouble?;
                    Err(Fault::violated("the lookups never finish"))?
                }
            };
            self.clone().accept(request, &lookups);
        }
    }

    fn accept(self: Rc<Self>, request: KmsRequest, lookups: &Crew) {
        match request {
            KmsRequest::KnownKeys(inquiry) => lookups.rely_on(self.answer_known(inquiry)),
            KmsRequest::LatestKeys(inquiry) => lookups.rely_on(self.answer_latest(inquiry)),
            KmsRequest::Metadata(inquiry) => lookups.rely_on(self.answer_metadata(inquiry)),
        }
    }

    async fn answer_known(
        self: Rc<Self>,
        inquiry: Inquiry<WantedKey, Vec<Grant>>,
    ) -> Result<(), Fault> {
        let endpoint = self.outside.policy().known_keys_endpoint;
        let question = Question::KnownKeys(&inquiry.wanted);
        let body = self.letter(question, self.refresh(), inquiry.trace);
        let found = self
            .request(&endpoint, &body, |response| self.read_grants(response))
            .await;
        self.answer(c"RESTLookupEKsByKeyIdsFailed", inquiry.reply, found)
    }

    async fn answer_latest(
        self: Rc<Self>,
        inquiry: Inquiry<DomainId, Vec<Grant>>,
    ) -> Result<(), Fault> {
        let endpoint = self.outside.policy().latest_keys_endpoint;
        let question = Question::LatestKeys(&inquiry.wanted);
        let body = self.letter(question, self.refresh(), inquiry.trace);
        let found = self
            .request(&endpoint, &body, |response| self.read_grants(response))
            .await;
        self.answer(c"RESTLookupEKsByDomainIdsFailed", inquiry.reply, found)
    }

    async fn answer_metadata(
        self: Rc<Self>,
        inquiry: Inquiry<DomainId, Vec<Metadata>>,
    ) -> Result<(), Fault> {
        let endpoint = self.outside.policy().metadata_endpoint;
        let question = Question::Metadata(&inquiry.wanted);
        let body = self.letter(question, self.refresh(), inquiry.trace);
        let found = self
            .request(&endpoint, &body, |response| self.read_metadata(response))
            .await;
        self.answer(c"RESTLookupBlobMetadataFailed", inquiry.reply, found)
    }

    fn answer<T>(
        &self,
        kind: &'static CStr,
        reply: Reply<T>,
        found: Result<T, Fault>,
    ) -> Result<(), Fault> {
        let verdict = found.as_ref().err().map(|fault| {
            self.host.report(Event::info(kind).because(*fault));
            (Verdict::from(*fault), *fault)
        });
        match verdict {
            Some((Verdict::Fatal, fault)) => Err(fault),
            Some((Verdict::Answerable, _)) | None => {
                reply.send(found);
                Ok(())
            }
        }
    }

    fn refresh(&self) -> UrlRefresh {
        match self.outside.policy().renewal {
            Renewal::Every(interval) if self.host.now() - self.renewed.get() > interval => {
                UrlRefresh::Wanted
            }
            Renewal::Every(_) | Renewal::Never => UrlRefresh::Unwanted,
        }
    }

    pub fn letter(
        &self,
        question: Question<'_>,
        refresh: UrlRefresh,
        trace: Option<UniqueId>,
    ) -> Vec<u8> {
        let policy = self.outside.policy();
        let version = match question {
            Question::LatestKeys(_) => policy.key_version,
            Question::KnownKeys(_) | Question::Metadata(_) => policy.metadata_version,
        };
        let letter = Letter {
            version,
            question,
            tokens: &self.tokens.borrow(),
            refresh,
            trace,
        };
        Json::from(&letter).to_bytes()
    }

    pub fn read_grants(&self, response: &Response) -> Result<Vec<Grant>, Fault> {
        self.grants_in(response)
            .map_err(|complaint| self.log(complaint))
    }

    fn grants_in(&self, response: &Response) -> Result<Vec<Grant>, Complaint> {
        let policy = self.outside.policy();
        let content = response.accepted()?;
        let event = Event::info(c"RESTParseEncryptCipherResponseStart");
        self.remark(Verbosity::Verbose, event);
        let document = Document::open(content, policy.newest_key_version)?;
        let check = |secret: &[u8]| self.outside.check_value(secret);
        let grants = document
            .grants(policy.longest_key, check)?
            .map(|grant| grant.inspect(|grant| self.remark(Verbosity::Debug, found(grant))))
            .collect::<Result<Vec<_>, _>>()?;
        self.adopt(document.urls());
        Ok(grants)
    }

    fn remark(&self, verbosity: Verbosity, event: Event) {
        if self.outside.verbosity() >= verbosity {
            self.host.report(event);
        }
    }

    pub fn read_metadata(&self, response: &Response) -> Result<Vec<Metadata>, Fault> {
        self.metadata_in(response)
            .map_err(|complaint| self.log(complaint))
    }

    fn metadata_in(&self, response: &Response) -> Result<Vec<Metadata>, Complaint> {
        let newest = self.outside.policy().newest_metadata_version;
        let document = Document::open(response.accepted()?, newest)?;
        let metadata = document.metadata(self.host.now())?;
        self.adopt(document.urls());
        Ok(metadata)
    }

    fn log(&self, complaint: Complaint) -> Fault {
        complaint
            .event
            .into_iter()
            .for_each(|event| self.host.report(event));
        complaint.fault
    }

    fn adopt(&self, listing: UrlListing) {
        match listing {
            UrlListing::Absent => {}
            UrlListing::Broken { urls, culprit } => {
                self.replace_urls(urls);
                let event = Event::new(Severity::Alarm, c"RESTDiscoverKmsUrlsMalformedResp")
                    .detail(c"UrlType", culprit);
                self.host.report(event);
                let event = Event::info(c"RESTRefreshKmsUrlsFailed").because(OPERATION_FAILED);
                self.host.report(event);
            }
            UrlListing::Complete(urls) => {
                self.replace_urls(urls);
                self.renewed.set(self.host.now());
            }
        }
    }

    fn replace_urls(&self, urls: Vec<KmsUrl>) {
        let mut pool = self.urls.borrow_mut();
        pool.drain().iter().for_each(|url| {
            self.host.report(
                Event::info(c"RESTDropCachedKmsUrls")
                    .detail(c"Url", &url.address)
                    .detail(c"NumRequests", url.requests as i64)
                    .detail(c"NumFailedResponses", url.failed_responses as i64)
                    .detail(c"NumRespParseFailures", url.malformed_responses as i64),
            );
        });
        urls.iter().for_each(|url| {
            let event = Event::info(c"RESTExtractDiscoverKmsUrlsAddUrl");
            self.remark(Verbosity::Info, event.detail(c"Url", &url.address));
        });
        pool.add(urls);
    }

    async fn request<T>(
        &self,
        endpoint: &[u8],
        body: &[u8],
        read: impl Fn(&Response) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let call = Call {
            pass: Pass::Cached,
            id: self.outside.unique_id(),
            endpoint,
            body,
        };
        match self.sweep(call, &read).await? {
            Some(answer) => Ok(answer),
            None => {
                self.discover().await?;
                let call = Call {
                    pass: Pass::Rediscovered,
                    ..call
                };
                self.sweep(call, &read).await?.ok_or_else(|| {
                    let event = Event::info(c"RESTKmsRequestFailed").detail(c"RequestID", call.id);
                    self.remark(Verbosity::Verbose, event);
                    KEYS_FETCH_FAILED
                })
            }
        }
    }

    async fn sweep<T>(
        &self,
        call: Call<'_>,
        read: &impl Fn(&Response) -> Result<T, Fault>,
    ) -> Result<Option<T>, Fault> {
        let mut tried = Vec::new();
        let mut answer = None;
        while answer.is_none()
            && let Some(mut url) = self.next_url()
        {
            answer = match self.attempt(&url, call, read).await {
                Attempt::Answered(answer) => {
                    url.requests += 1;
                    Some(answer)
                }
                Attempt::Misread => {
                    url.requests += 1;
                    url.malformed_responses += 1;
                    None
                }
                Attempt::Refused => {
                    url.failed_responses += 1;
                    None
                }
                Attempt::Unreachable(fault) => Err(fault)?,
            };
            tried.push(url);
        }
        if answer.is_some() {
            self.urls.borrow_mut().add(tried);
        }
        Ok(answer)
    }

    fn next_url(&self) -> Option<KmsUrl> {
        self.urls.borrow_mut().take_best()
    }

    async fn attempt<T>(
        &self,
        url: &KmsUrl,
        call: Call<'_>,
        read: &impl Fn(&Response) -> Result<T, Fault>,
    ) -> Attempt<T> {
        let warning = |kind| Event::new(Severity::Warning, kind).detail(c"RequestID", call.id);
        let complain = |event: Event, fault| self.host.report(event.because(fault));
        match self.post(url, call).await {
            Ok(response) => read(&response).map_or_else(
                |fault| {
                    complain(
                        warning(c"KmsRequestRespParseFailure").by(Reporter::Nobody),
                        fault,
                    );
                    Attempt::Misread
                },
                Attempt::Answered,
            ),
            Err(fault) => match (call.pass, Setback::from(fault)) {
                (Pass::Rediscovered, Setback::Unreachable) => {
                    complain(warning(c"KmsRequestFailedUnreachable"), fault);
                    Attempt::Unreachable(fault)
                }
                _ => {
                    complain(warning(c"KmsRequestError"), fault);
                    Attempt::Refused
                }
            },
        }
    }

    async fn post(&self, url: &KmsUrl, call: Call<'_>) -> Result<Response, Fault> {
        let address = url.endpoint(call.endpoint).inspect_err(|_| {
            let event = Event::new(Severity::Warning, c"RESTGetFullUrlEmptyEndpoint");
            self.host.report(event);
        })?;
        let event = Event::info(c"RESTKmsRequestImpl")
            .detail(c"Pass", call.pass)
            .detail(c"RequestID", call.id)
            .detail(c"FullUrl", &address);
        self.remark(Verbosity::Debug, event);
        self.outside.post(&address, call.body).await
    }

    async fn discover(&self) -> Result<(), Fault> {
        let policy = self.outside.policy();
        match policy.sourcing {
            Sourcing::Files => self.discover_in(&policy.urls_file).await,
            Sourcing::Unknown => Err(NOT_IMPLEMENTED),
        }
    }

    pub async fn discover_in(&self, path: &[u8]) -> Result<(), Fault> {
        let missing = Event::new(Severity::Alarm, c"RESTDiscoverKmsUrlsFileNotFound");
        self.present(path, missing)?;
        let file = self.outside.open(path).await?;
        let size = file.size().await?;
        let contents = self
            .contents(&file, size, short_read(Severity::Alarm, path))
            .await?;
        let urls = KmsUrl::listed_in(&contents).map(|ListedUrl { line, url }| {
            let event = Event::info(c"RESTParseDiscoverKmsUrlsAddUrl")
                .detail(c"OrgUrl", Bytes::copy_from_slice(line))
                .detail(c"TrimUrl", &url.address);
            self.host.report(event);
            url
        });
        self.urls.borrow_mut().add(urls);
        Ok(())
    }

    fn present(&self, path: &[u8], complaint: Event) -> Result<(), Fault> {
        match self.outside.presence(path) {
            Presence::Present => Ok(()),
            Presence::Absent => {
                self.host.report(complaint);
                Err(INVALID_KMS_CONFIG)
            }
        }
    }

    async fn contents(
        &self,
        file: &O::File,
        size: i64,
        complaint: Event,
    ) -> Result<Vec<u8>, Fault> {
        let contents = file.read(size).await?;
        match contents.len() as i64 == size {
            true => Ok(contents),
            false => {
                self.host.report(
                    complaint
                        .detail(c"Expected", size)
                        .detail(c"Actual", contents.len()),
                );
                Err(Fault::IO)
            }
        }
    }

    async fn procure_tokens(&self) -> Result<(), Fault> {
        let policy = self.outside.policy();
        match policy.sourcing {
            Sourcing::Files => self.procure_tokens_in(&policy.tokens).await,
            Sourcing::Unknown => Err(NOT_IMPLEMENTED),
        }
    }

    pub async fn procure_tokens_in(&self, details: &[u8]) -> Result<(), Fault> {
        let files = self.token_files(details)?;
        self.tokens.borrow_mut().clear();
        let mut total = 0;
        for (name, path) in files {
            let token = self.token(&path, &mut total).await?;
            self.host.report(
                Event::info(c"RESTValidationTokenReadFile")
                    .detail(c"TokenName", &name)
                    .detail(c"TokenSize", token.value.len())
                    .detail(c"TokenFilePath", &path)
                    .detail(c"TotalPayloadSize", total),
            );
            self.tokens.borrow_mut().insert(name, token);
        }
        Ok(())
    }

    fn token_files(&self, details: &[u8]) -> Result<BTreeMap<Bytes, Bytes>, Fault> {
        match details {
            [] => {
                self.host
                    .report(Event::info(c"RESTValidationTokenEmptyFileDetails"));
                Err(INVALID_KMS_CONFIG)
            }
            _ => {
                self.host.report(
                    Event::info(c"RESTValidationToken")
                        .detail(c"DetailsStr", Bytes::copy_from_slice(details)),
                );
                self.listed_tokens(details)
            }
        }
    }

    fn listed_tokens(&self, details: &[u8]) -> Result<BTreeMap<Bytes, Bytes>, Fault> {
        TokenFile::listed_in(details).try_fold(BTreeMap::new(), |mut files, listed| {
            let TokenFile { name, path } = listed.inspect_err(|_| {
                let event = Event::info(c"RESTValidationTokenFileDetailsMalformed");
                self.host
                    .report(event.detail(c"FileDetails", Bytes::copy_from_slice(details)));
            })?;
            let missing = Event::info(c"RESTValidationTokenFileNotFound")
                .detail(c"TokenName", &name)
                .detail(c"Filename", &path);
            self.present(&path, missing)?;
            let event = Event::info(c"RESTValidationToken")
                .detail(c"FName", &name)
                .detail(c"Filename", &path);
            self.host.report(event);
            files.entry(name).or_insert(path);
            Ok(files)
        })
    }

    async fn token(&self, path: &Bytes, total: &mut i64) -> Result<Token, Fault> {
        let policy = self.outside.policy();
        let file = self.outside.open(path).await?;
        let size = file.size().await?;
        let too_large = Event::new(Severity::Alarm, c"RESTValidationTokenFileTooLarge")
            .detail(c"FileName", path)
            .detail(c"Size", size);
        self.within(size, policy.token_limit, FILE_TOO_LARGE, too_large)?;
        *total += size;
        let too_large = Event::new(Severity::Alarm, c"RESTValidationTokenPayloadTooLarge");
        self.within(*total, policy.tokens_limit, VALUE_TOO_LARGE, too_large)?;
        let contents = self
            .contents(&file, size, short_read(Severity::Error, path))
            .await?;
        let value = match policy.line_ending {
            LineEnding::Kept => contents.as_slice(),
            LineEnding::Stripped => without_trailing(&contents, b'\n'),
        };
        Ok(Token {
            value: Bytes::copy_from_slice(value),
            path: path.clone(),
            read_at: self.host.now(),
        })
    }

    fn within(&self, size: i64, limit: i64, fault: Fault, complaint: Event) -> Result<(), Fault> {
        match size > limit {
            false => Ok(()),
            true => {
                self.host.report(complaint.detail(c"MaxAllowedSize", limit));
                Err(fault)
            }
        }
    }
}

fn short_read(severity: Severity, path: &[u8]) -> Event {
    let event = Event::new(severity, c"RESTDiscoveryKmsUrlFileReadShort");
    event.detail(c"Filename", Bytes::copy_from_slice(path))
}

fn found(grant: &Grant) -> Event {
    let CipherKey {
        address,
        secret,
        check,
    } = &grant.key;
    let event = Event::info(c"RESTParseEncryptCipherResponse")
        .detail(c"DomainId", address.domain.0)
        .detail(c"BaseCipherId", address.key.0.to_string())
        .detail(c"BaseCipherLen", secret.len())
        .detail(c"BaseCipherKCV", i64::from(check.0));
    let event = grant
        .refresh_after
        .into_iter()
        .fold(event, |event, after| event.detail(c"RefreshAt", after));
    grant
        .expire_after
        .into_iter()
        .fold(event, |event, after| event.detail(c"ExpireAt", after))
}
