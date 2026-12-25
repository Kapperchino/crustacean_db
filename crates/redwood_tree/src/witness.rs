use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::host::Host;

use crate::{
    link::PageId,
    node::Kind,
    pager::{Domain, Domains, KeyRole, Keyring},
    tree::Bounds,
};

const SAMPLE_SIZE: usize = 1000;

type Key = Rc<[u8]>;

#[derive(Clone, Debug)]
struct Boundaries {
    lower: Key,
    upper: Key,
    height: u8,
    domain: Option<Domain>,
}

#[derive(Clone, Copy, Debug)]
pub struct Written<'a> {
    pub id: PageId,
    pub version: Version,
    pub height: u8,
    pub bounds: Bounds<'a>,
    pub domain: Option<Domain>,
}

#[derive(Clone, Copy, Debug)]
pub struct Boundary<'a> {
    pub id: PageId,
    pub version: Version,
    pub lower: &'a [u8],
    pub upper: &'a [u8],
    pub domain: Option<Domain>,
}

#[derive(Default)]
struct Memory {
    pages: HashMap<PageId, BTreeMap<Version, Boundaries>>,
    samples: Vec<Key>,
    population: usize,
}

#[derive(Default)]
pub struct Witness(RefCell<Memory>);

thread_local! {
    static WITNESSES: RefCell<HashMap<String, Rc<Witness>>> = RefCell::default();
}

impl Witness {
    pub fn named(name: &str) -> Rc<Self> {
        WITNESSES.with_borrow_mut(|witnesses| witnesses.entry(name.into()).or_default().clone())
    }

    pub fn samples(&self) -> usize {
        self.0.borrow().samples.len()
    }

    pub fn sample(&self, index: usize) -> Rc<[u8]> {
        self.0.borrow().samples[index].clone()
    }

    pub fn record(&self, host: &impl Host, keys: &impl Keyring, written: Written<'_>) {
        let mut memory = self.0.borrow_mut();
        let boundaries = Boundaries {
            lower: written.bounds.lower.key.into(),
            upper: written.bounds.upper.key.into(),
            height: written.height,
            domain: written.domain,
        };
        memory.take_sample(host, &boundaries.lower);
        memory.take_sample(host, &boundaries.upper);
        if let Some(domain) = written.domain {
            assert!(
                keys.domains() == Domains::Separate
                    && keys.admits(domain, &boundaries.lower, KeyRole::Boundary),
                "the lower bound of page {written:?} is outside its domain"
            );
        }
        let previous = memory
            .pages
            .entry(written.id)
            .or_default()
            .insert(written.version, boundaries);
        assert!(
            previous.is_none(),
            "page {written:?} was written twice in one version"
        );
    }

    pub fn role_of_keys(&self, decoding: Boundary<'_>) -> KeyRole {
        let memory = self.0.borrow();
        let (_, written) = memory.pages[&decoding.id]
            .range(..=decoding.version)
            .next_back()
            .expect("a page is written before it is read");
        assert!(
            *written.lower == *decoding.lower
                && *written.upper == *decoding.upper
                && written.domain == decoding.domain,
            "page {decoding:?} was written as {written:?}"
        );
        match Kind::at_height(written.height) {
            Kind::Leaf => KeyRole::Record,
            Kind::Branch => KeyRole::Boundary,
        }
    }

    pub fn moved(&self, version: Version, from: PageId, to: PageId) {
        let mut memory = self.0.borrow_mut();
        let latest = memory
            .pages
            .get(&from)
            .and_then(|versions| versions.last_key_value())
            .map(|(_, boundaries)| boundaries.clone())
            .expect("a page is written before it moves");
        memory.pages.entry(to).or_default().insert(version, latest);
    }

    pub fn forget_after(&self, version: Version) {
        self.0.borrow_mut().pages.retain(|_, versions| {
            versions.retain(|written, _| *written <= version);
            !versions.is_empty()
        });
    }
}

impl Memory {
    fn take_sample(&mut self, host: &impl Host, key: &Key) {
        match self.population {
            0..=SAMPLE_SIZE => self.samples.push(key.clone()),
            population if host.uniform() < SAMPLE_SIZE as f64 / population as f64 => {
                let replaced = host.between(0..SAMPLE_SIZE as i64) as usize;
                self.samples[replaced] = key.clone();
            }
            _ => {}
        }
        self.population += 1;
    }
}
