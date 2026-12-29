use std::{collections::VecDeque, rc::Rc};

use bytes::Bytes;
use crustacean_runtime::{
    actor::Actor,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::{
    StreamExt,
    channel::mpsc,
    future::{Either, pending, select},
};

use crate::{
    blob::{
        endpoint::{Endpoint, Errand, Store, granted},
        knobs::Knob,
        listing::{Depth, Filter, Lister, Object},
    },
    encoding::checksum,
    faults::{BAD_RESPONSE, CHECKSUM_FAILED, FILE_TOO_LARGE},
    message::{Headers, Response, Verb},
    xml::Element,
};

const MISSING: i32 = 404;
const DONE: &[i32] = &[200];
const FOUND_OR_MISSING: &[i32] = &[200, MISSING];
const READ_OR_MISSING: &[i32] = &[200, 206, MISSING];
const DELETED_OR_MISSING: &[i32] = &[200, 204, MISSING];
const CREATED_OR_KNOWN: &[i32] = &[200, 409];
const ENCRYPTION: &str = "x-amz-server-side-encryption";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Missing,
}

impl From<&Response> for Presence {
    fn from(response: &Response) -> Self {
        match response.status {
            MISSING => Self::Missing,
            _ => Self::Present,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Sealed {
    pub content: Bytes,
    pub checksum: Bytes,
}

impl From<Bytes> for Sealed {
    fn from(content: Bytes) -> Self {
        Self {
            checksum: checksum(&content),
            content,
        }
    }
}

impl Sealed {
    fn verify(&self, response: &Response) -> Result<(), Fault> {
        let told = response.headers.get("Content-MD5");
        told.is_none_or(|told| *told == self.checksum)
            .then_some(())
            .ok_or(CHECKSUM_FAILED)
    }
}

#[derive(Clone, Debug)]
pub struct PartName {
    pub object: String,
    pub upload: String,
    pub number: usize,
}

#[derive(Clone, Debug)]
pub struct Part {
    pub number: usize,
    pub tag: String,
}

pub struct Bucket<S: Store> {
    pub endpoint: Rc<Endpoint<S>>,
    pub name: String,
}

impl<S: Store> Clone for Bucket<S> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            name: self.name.clone(),
        }
    }
}

impl<S: Store> Bucket<S> {
    fn root(&self) -> String {
        let host = &self.endpoint.address.destination.host;
        match host.starts_with(&format!("{}.", self.name)) {
            true => String::new(),
            false => format!("/{}", self.name),
        }
    }

    fn resource(&self, object: &str) -> String {
        match object {
            "" => self.root(),
            object => format!("{}/{object}", self.root()),
        }
    }

    async fn probe(&self, object: &str) -> Result<Response, Fault> {
        granted(&self.endpoint.limits.reads).await?;
        let errand = Errand::new(Verb::Head, self.resource(object), FOUND_OR_MISSING);
        self.endpoint.request(errand).await
    }

    pub async fn presence(&self) -> Result<Presence, Fault> {
        Ok((&self.probe("").await?).into())
    }

    pub async fn presence_of(&self, object: &str) -> Result<Presence, Fault> {
        Ok((&self.probe(object).await?).into())
    }

    pub async fn bytes_of(&self, object: &str) -> Result<i64, Fault> {
        let response = self.probe(object).await?;
        match Presence::from(&response) {
            Presence::Present => Ok(response.bytes),
            Presence::Missing => Err(Fault::MISSING),
        }
    }

    pub async fn create(&self) -> Result<(), Fault> {
        granted(&self.endpoint.limits.writes).await?;
        match self.presence().await? {
            Presence::Present => Ok(()),
            Presence::Missing => {
                let content = match self.endpoint.address.region.as_str() {
                    "" => String::new(),
                    region => format!(
                        "<CreateBucketConfiguration \
                         xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">  \
                         <LocationConstraint>{region}</LocationConstraint>\
                         </CreateBucketConfiguration>"
                    ),
                };
                let errand = Errand {
                    content: content.into(),
                    ..Errand::new(Verb::Put, self.resource(""), CREATED_OR_KNOWN)
                };
                self.endpoint.request(errand).await.map(drop)
            }
        }
    }

    pub async fn read(&self, object: &str, offset: i64, bytes: i64) -> Result<Bytes, Fault> {
        match bytes {
            ..=0 => Ok(Bytes::new()),
            bytes => {
                granted(&self.endpoint.limits.reads).await?;
                let mut headers = Headers::default();
                let last = offset + bytes - 1;
                headers.set("Range", format!("bytes={offset}-{last}"));
                let errand = Errand {
                    headers,
                    ..Errand::new(Verb::Get, self.resource(object), READ_OR_MISSING)
                };
                let response = self.endpoint.request(errand).await?;
                let is_whole = response.bytes == response.content.len() as i64;
                match (Presence::from(&response), is_whole) {
                    (Presence::Missing, _) => Err(Fault::MISSING),
                    (Presence::Present, false) => Err(Fault::IO),
                    (Presence::Present, true) => {
                        let mut content = response.content;
                        content.truncate(bytes as usize);
                        Ok(content)
                    }
                }
            }
        }
    }

    pub async fn delete(&self, object: &str) -> Result<(), Fault> {
        granted(&self.endpoint.limits.deletions).await?;
        let errand = Errand::new(Verb::Delete, self.resource(object), DELETED_OR_MISSING);
        let response = self.endpoint.request(errand).await?;
        if let Presence::Missing = Presence::from(&response) {
            self.endpoint.store.host().report(
                Event::new(Severity::Alarm, c"S3BlobStoreEndpointDeleteObjectMissing")
                    .unnamed()
                    .detail(c"Host", self.endpoint.address.destination.host.clone())
                    .detail(c"Bucket", self.name.clone())
                    .detail(c"Object", object.to_owned()),
            );
        }
        Ok(())
    }

    fn longest_upload(&self) -> i64 {
        self.endpoint.knob(Knob::MultipartMaxPartSize)
    }

    pub async fn write(&self, object: &str, content: Bytes) -> Result<(), Fault> {
        let is_small = content.len() as i64 <= self.longest_upload();
        is_small.then_some(()).ok_or(FILE_TOO_LARGE)?;
        let host = self.endpoint.store.host();
        if let Some(rest) = host.give_way(Priority::DEFAULT_YIELD) {
            rest.await?;
        }
        self.write_sealed(object, content.into()).await
    }

    fn sealed_headers(&self, sealed: &Sealed) -> Headers {
        let mut headers = Headers::default();
        headers.set("Content-MD5", sealed.checksum.clone());
        headers
    }

    fn encrypt(&self, headers: &mut Headers) {
        let encryption = &self.endpoint.store.store_knobs().encryption;
        if !encryption.is_empty() {
            headers.set(ENCRYPTION, encryption.clone());
        }
    }

    pub async fn write_sealed(&self, object: &str, sealed: Sealed) -> Result<(), Fault> {
        let is_small = sealed.content.len() as i64 <= self.longest_upload();
        is_small.then_some(()).ok_or(FILE_TOO_LARGE)?;
        granted(&self.endpoint.limits.writes).await?;
        let uploads = self.endpoint.uploads.clone();
        let _permit = uploads.take(1, Priority::DEFAULT_YIELD).await?;
        let mut headers = self.sealed_headers(&sealed);
        self.encrypt(&mut headers);
        let errand = Errand {
            headers,
            content: sealed.content.clone(),
            ..Errand::new(Verb::Put, self.resource(object), DONE)
        };
        sealed.verify(&self.endpoint.request(errand).await?)
    }

    pub async fn begin_upload(&self, object: &str) -> Result<String, Fault> {
        granted(&self.endpoint.limits.writes).await?;
        let resource = format!("{}?uploads", self.resource(object));
        let mut headers = Headers::default();
        self.encrypt(&mut headers);
        let errand = Errand {
            headers,
            ..Errand::new(Verb::Post, resource, DONE)
        };
        let response = self.endpoint.request(errand).await?;
        Element::parse(&response.content)
            .ok()
            .filter(|result| result.name == "InitiateMultipartUploadResult")
            .and_then(|result| Some(result.first("UploadId")?.text.clone()))
            .ok_or(BAD_RESPONSE)
    }

    pub async fn upload_part(&self, name: &PartName, sealed: Sealed) -> Result<String, Fault> {
        granted(&self.endpoint.limits.writes).await?;
        let uploads = self.endpoint.uploads.clone();
        let _permit = uploads.take(1, Priority::DEFAULT_YIELD).await?;
        let PartName {
            object,
            upload,
            number,
        } = name;
        let resource = self.resource(object);
        let resource = format!("{resource}?partNumber={number}&uploadId={upload}");
        let errand = Errand {
            headers: self.sealed_headers(&sealed),
            content: sealed.content.clone(),
            ..Errand::new(Verb::Put, resource, DONE)
        };
        let response = self.endpoint.request(errand).await?;
        sealed.verify(&response)?;
        response
            .headers
            .get("ETag")
            .filter(|tag| !tag.is_empty())
            .map(|tag| String::from_utf8_lossy(tag).into_owned())
            .ok_or(BAD_RESPONSE)
    }

    pub async fn finish_upload(
        &self,
        object: &str,
        upload: &str,
        parts: &[Part],
    ) -> Result<(), Fault> {
        granted(&self.endpoint.limits.writes).await?;
        let parts: String = parts
            .iter()
            .map(|Part { number, tag }| {
                format!("<Part><PartNumber>{number}</PartNumber><ETag>{tag}</ETag></Part>\n")
            })
            .collect();
        let manifest = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>");
        let resource = format!("{}?uploadId={upload}", self.resource(object));
        let errand = Errand {
            content: manifest.into(),
            ..Errand::new(Verb::Post, resource, DONE)
        };
        self.endpoint.request(errand).await.map(drop)
    }

    fn lister(&self, depth: Depth, filter: Filter, deliver: Rc<dyn Fn(Vec<Object>)>) -> Lister<S> {
        Lister {
            endpoint: self.endpoint.clone(),
            root: self.root(),
            depth,
            filter,
            deliver,
        }
    }

    pub async fn list(
        &self,
        prefix: &str,
        depth: Depth,
        filter: Filter,
    ) -> Result<Vec<Object>, Fault> {
        let found = Rc::new(std::cell::RefCell::new(Vec::new()));
        let kept = found.clone();
        let deliver = Rc::new(move |mut page| kept.borrow_mut().append(&mut page));
        self.lister(depth, filter, deliver)
            .list(prefix.into())
            .await?;
        Ok(found.take())
    }

    pub async fn delete_all(
        &self,
        prefix: &str,
        deleted: impl Fn(&Object) + Clone + 'static,
    ) -> Result<(), Fault> {
        let (pages, mut arriving) = mpsc::unbounded();
        let deliver = Rc::new(move |page| {
            pages.unbounded_send(page).ok();
        });
        let lister = self.lister(Depth::Every, Rc::new(|_| true), deliver);
        let mut listing = Some(Actor::launch(lister.list(prefix.into())));
        let mut deletions: VecDeque<Actor<()>> = VecDeque::new();
        let most = self.endpoint.store.store_knobs().deletions;
        let mut page = Some(Vec::new());
        while let Some(objects) = page {
            deletions.extend(objects.into_iter().map(|object: Object| {
                let (bucket, deleted) = (self.clone(), deleted.clone());
                Actor::launch(async move {
                    bucket.delete(&object.name).await?;
                    deleted(&object);
                    Ok(())
                })
            }));
            while deletions.len() > most {
                settle_first(&mut deletions).await?;
            }
            page = next_page(&mut listing, &mut arriving).await?;
        }
        while !deletions.is_empty() {
            settle_first(&mut deletions).await?;
        }
        Ok(())
    }
}

async fn settle_first(deletions: &mut VecDeque<Actor<()>>) -> Result<(), Fault> {
    match deletions.front_mut() {
        Some(first) => first.await?,
        None => {}
    }
    deletions.pop_front();
    Ok(())
}

async fn next_page(
    listing: &mut Option<Actor<()>>,
    arriving: &mut mpsc::UnboundedReceiver<Vec<Object>>,
) -> Result<Option<Vec<Object>>, Fault> {
    let failing = async {
        match listing.as_mut() {
            Some(listing) => match listing.await {
                Ok(()) => pending().await,
                Err(fault) => fault,
            },
            None => pending().await,
        }
    };
    match select(arriving.next(), Box::pin(failing)).await {
        Either::Left((page, _)) => Ok(page),
        Either::Right((fault, _)) => Err(fault),
    }
}
