use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::{
    actor::Actor,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    blob::endpoint::{Endpoint, Errand, Store},
    faults::BAD_RESPONSE,
    message::Verb,
    xml::Element,
};

const FOUND: &[i32] = &[200];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub name: String,
    pub bytes: i64,
}

pub type Filter = Rc<dyn Fn(&str) -> bool>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Depth {
    Flat,
    Every,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    More,
    Exhausted,
}

pub struct Lister<S: Store> {
    pub endpoint: Rc<Endpoint<S>>,
    pub root: String,
    pub depth: Depth,
    pub filter: Filter,
    pub deliver: Rc<dyn Fn(Vec<Object>)>,
}

impl<S: Store> Clone for Lister<S> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            root: self.root.clone(),
            filter: self.filter.clone(),
            deliver: self.deliver.clone(),
            depth: self.depth,
        }
    }
}

struct Sheet {
    objects: Vec<Object>,
    folders: Vec<String>,
    supply: Supply,
}

fn number(text: &str) -> i64 {
    let text = text.trim_start();
    let end = text.find(|letter: char| !letter.is_ascii_digit());
    text[..end.unwrap_or(text.len())].parse().unwrap_or(0)
}

impl Sheet {
    fn read(content: &[u8], before: Supply) -> Result<Self, Fault> {
        let result = Element::parse(content).map_err(|_| BAD_RESPONSE)?;
        let is_listing = result.name == "ListBucketResult";
        is_listing.then_some(()).ok_or(BAD_RESPONSE)?;
        let sheet = Self {
            objects: Vec::new(),
            folders: Vec::new(),
            supply: before,
        };
        result
            .children
            .iter()
            .try_fold(sheet, |mut sheet, child| match child.name.as_str() {
                "IsTruncated" => {
                    sheet.supply = match child.text.as_str() {
                        "true" => Supply::More,
                        "false" => Supply::Exhausted,
                        _ => Err(BAD_RESPONSE)?,
                    };
                    Ok(sheet)
                }
                "Contents" => {
                    let part = |name| child.first(name).ok_or(BAD_RESPONSE);
                    sheet.objects.push(Object {
                        name: part("Key")?.text.clone(),
                        bytes: number(&part("Size")?.text),
                    });
                    Ok(sheet)
                }
                "CommonPrefixes" => {
                    let prefixes = child.named("Prefix").map(|prefix| prefix.text.clone());
                    sheet.folders.extend(prefixes);
                    Ok(sheet)
                }
                _ => Ok(sheet),
            })
    }

    fn last_name(&self) -> String {
        let object = self.objects.last().map(|object| &object.name);
        let ends = [self.folders.last(), object];
        ends.into_iter()
            .flatten()
            .max()
            .cloned()
            .unwrap_or_default()
    }
}

impl<S: Store> Lister<S> {
    fn resource(&self, prefix: &str) -> String {
        let delimiter = match self.depth {
            Depth::Flat => "",
            Depth::Every => "&delimiter=/",
        };
        format!(
            "{}/?max-keys=1000&prefix={prefix}{delimiter}&marker=",
            self.root
        )
    }

    pub async fn list(self, prefix: String) -> Result<(), Fault> {
        let resource = self.resource(&prefix);
        let mut marker = String::new();
        let mut supply = Supply::More;
        let mut folders: Vec<Actor<()>> = Vec::new();
        while supply == Supply::More {
            let resource = format!("{resource}{marker}");
            let content = self.fetch(&resource).await?;
            let sheet =
                Sheet::read(&content, supply).inspect_err(|fault| self.doubt(&resource, *fault))?;
            marker = sheet.last_name();
            supply = sheet.supply;
            sheet
                .folders
                .iter()
                .filter(|folder| (self.filter)(folder))
                .for_each(|folder| {
                    let listing = self.clone().list(folder.clone());
                    folders.push(Actor::launch(Box::pin(listing)));
                });
            (self.deliver)(sheet.objects);
            if supply == Supply::More && marker.is_empty() {
                self.report(
                    Event::new(Severity::Warning, c"S3BlobStoreEndpointListNoNextMarker"),
                    &resource,
                );
                self.doubt(&resource, BAD_RESPONSE);
                Err(BAD_RESPONSE)?;
            }
        }
        for folder in folders {
            folder.await?;
        }
        Ok(())
    }

    async fn fetch(&self, resource: &str) -> Result<Bytes, Fault> {
        let lists = self.endpoint.lists.clone();
        let _permit = lists.take(1, Priority::DEFAULT_YIELD).await?;
        let errand = Errand::new(Verb::Get, resource.into(), FOUND);
        Ok(self.endpoint.request(errand).await?.content)
    }

    fn doubt(&self, resource: &str, fault: Fault) {
        let kind = c"S3BlobStoreEndpointListResultParseError";
        self.report(Event::new(Severity::Warning, kind).because(fault), resource);
    }

    fn report(&self, event: Event, resource: &str) {
        self.endpoint.store.host().report(
            event
                .unnamed()
                .repeated(Repetition::OncePerMinute)
                .detail(c"Resource", resource.to_owned()),
        );
    }
}
