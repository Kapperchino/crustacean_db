use std::{cell::RefCell, collections::HashMap, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    DB_BEGIN, DB_END,
    cursor::{Cursor, Direction},
    decoded::{DecodeCache, Meter},
    link::{Link, PageId},
    node::{Kind, LEAF_HEIGHT, Node, NodeMut},
    pager::{Decoding, Domain, Draft, Fill, Observation, Page, Pager, Purpose},
    record::{Record, Records},
    split::{Plan, Slack, Splitter},
    tree::{Bounds, Overflow, Reach, Tree, TreeMut},
    witness::{Boundary, Witness, Written},
};

const PAGES_BETWEEN_YIELDS: usize = 101;

pub type Key = Rc<[u8]>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub lower: Key,
    pub upper: Key,
}

impl Span {
    pub fn everything() -> Self {
        Self {
            lower: DB_BEGIN.into(),
            upper: DB_END.into(),
        }
    }

    fn bounds(&self) -> Bounds<'_> {
        Bounds {
            lower: Record::boundary(&self.lower),
            upper: Record::boundary(&self.upper),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub slack: Slack,
    pub cached_from_height: i64,
    pub imbalance: usize,
    pub sweep: SweepLimits,
}

#[derive(Clone, Copy, Debug)]
pub struct SweepLimits {
    pub batch: usize,
    pub fewest_pages: i64,
    pub most_pages: i64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Siblings {
    bits: u32,
    count: u32,
}

impl Siblings {
    fn mask(id: PageId) -> u32 {
        1 << (id.0 & 31)
    }

    pub fn note(&mut self, id: PageId) {
        self.count += u32::from(!self.may_include(id));
        self.bits |= Self::mask(id);
    }

    pub fn may_include(&self, id: PageId) -> bool {
        self.bits & Self::mask(id) != 0
    }

    pub fn count(&self) -> u32 {
        self.count
    }
}

pub struct Entry<P: Pager> {
    pub page: P::Page,
    pub cursor: Cursor,
}

impl<P: Pager> Entry<P> {
    pub fn node(&self) -> Node<'_> {
        Node::new(self.page.bytes())
    }

    pub fn tree(&self) -> Tree<'_> {
        self.node().tree()
    }

    pub fn has_link(&self) -> bool {
        self.cursor
            .item(self.tree())
            .is_some_and(|item| item.record().value.is_some())
    }

    pub fn step(&mut self, direction: Direction) {
        let tree = Node::new(self.page.bytes()).tree();
        self.cursor.advance(tree, direction);
    }
}

pub struct Rebuild {
    pub span: Span,
    pub height: u8,
    pub version: Version,
    pub previous: Option<Link>,
    pub parent: PageId,
}

struct Sheet<'a> {
    records: &'a [Record<'a>],
    bounds: Bounds<'a>,
    plan: Plan,
    placement: Placement<'a>,
}

#[derive(Clone, Copy)]
enum Placement<'a> {
    Over(PageId),
    Instead(&'a Link),
    New,
}

pub struct Shelf<H, P> {
    pub host: H,
    pub pager: P,
    pub settings: Settings,
    meter: Meter,
    witness: Option<Rc<Witness>>,
    updates: RefCell<HashMap<PageId, Siblings>>,
}

impl<H: Host, P: Pager> Shelf<H, P> {
    pub fn new(
        host: H,
        pager: P,
        settings: Settings,
        meter: Meter,
        witness: Option<Rc<Witness>>,
    ) -> Self {
        Self {
            host,
            pager,
            settings,
            meter,
            witness,
            updates: RefCell::default(),
        }
    }

    fn overflowed(&self, capacity: usize, overflow: Overflow) -> Fault {
        self.host.report(
            Event::error(c"RedwoodDeltaTreeOverflow")
                .detail(c"PageSize", capacity)
                .detail(c"BytesWritten", overflow.needed),
        );
        Fault::violated("a page has room for its records")
    }

    pub fn forget_after(&self, version: Version) {
        if let Some(witness) = &self.witness {
            witness.forget_after(version);
        }
    }

    pub fn root_cursor(&self, page: &P::Page) -> Result<Cursor, Fault> {
        self.open(page, |meter| {
            DecodeCache::new(
                Record::boundary(DB_BEGIN),
                Record::boundary(DB_END),
                Some(meter),
            )
        })
    }

    pub fn child_cursor(&self, page: &P::Page, parent: &Entry<P>) -> Result<Cursor, Fault> {
        self.open(page, |meter| {
            let tree = parent.tree();
            parent.cursor.decode(tree);
            let next = parent.cursor.following(tree);
            let upper = next.item_or_upper(tree);
            let lower = parent.cursor.item_or_upper(tree);
            DecodeCache::new(lower.record(), upper.record(), Some(meter))
        })
    }

    fn open(
        &self,
        page: &P::Page,
        start: impl FnOnce(Meter) -> DecodeCache,
    ) -> Result<Cursor, Fault> {
        let cache = match page.decoding() {
            Decoding::Kept(cache) => cache,
            Decoding::Checked => Rc::new(start(self.meter)),
            Decoding::Unchecked => {
                let cache = Rc::new(start(self.meter));
                let height = i64::from(self.whole_node(page, cache.reach())?.height());
                match height >= self.settings.cached_from_height {
                    true => page.keep_decoding(&cache),
                    false => page.keep_checked(),
                }
                cache
            }
        };
        let cursor = Cursor::new(cache);
        cursor.publish();
        Ok(cursor)
    }

    pub fn whole_node<'a>(&self, page: &'a P::Page, reach: Reach) -> Result<Node<'a>, Fault> {
        Node::checked(page.bytes(), reach)
    }

    pub fn check(&self, version: Version, parent: &Entry<P>, child: &mut Entry<P>) {
        if let Some(witness) = &self.witness {
            let domain = child.page.domain();
            let role = {
                let tree = parent.tree();
                parent.cursor.decode(tree);
                let next = parent.cursor.following(tree);
                let upper = next.item_or_upper(tree);
                let lower = parent.cursor.item_or_upper(tree);
                let link = lower
                    .record()
                    .value
                    .and_then(Link::from_value)
                    .expect("a visited link leads to a page");
                witness.role_of_keys(Boundary {
                    id: link.first(),
                    version,
                    lower: lower.record().key,
                    upper: upper.record().key,
                    domain,
                })
            };
            if let Some(domain) = domain {
                let Entry { page, cursor } = child;
                let tree = Node::new(page.bytes()).tree();
                let fits = |cursor: &Cursor| {
                    cursor
                        .item(tree)
                        .is_none_or(|item| self.pager.admits(domain, item.record().key, role))
                };
                cursor.first(tree);
                assert!(fits(cursor), "the first key is outside {domain:?}");
                cursor.last(tree);
                assert!(fits(cursor), "the last key is outside {domain:?}");
            }
        }
    }

    pub fn siblings(&self, parent: PageId) -> Siblings {
        self.updates
            .borrow()
            .get(&parent)
            .copied()
            .unwrap_or_default()
    }

    pub fn keep_siblings(&self, parent: PageId, siblings: Siblings) {
        self.updates.borrow_mut().insert(parent, siblings);
    }

    pub fn discard(&self, height: u8, link: &Link, version: Version) -> Result<(), Fault> {
        link.ids()
            .iter()
            .try_for_each(|id| self.pager.free(*id, version))?;
        if height > LEAF_HEIGHT {
            self.updates.borrow_mut().remove(&link.first());
        }
        Ok(())
    }

    pub fn detach(
        &self,
        height: u8,
        id: PageId,
        version: Version,
    ) -> Result<Option<PageId>, Fault> {
        let detached = self.pager.detach(id, version)?;
        if let Some(detached) = detached {
            self.moved(version, id, detached);
            self.pager.observe(Observation::Detached { height });
        }
        Ok(detached)
    }

    fn moved(&self, version: Version, from: PageId, to: PageId) {
        if let Some(witness) = &self.witness {
            witness.moved(version, from, to);
        }
    }

    async fn allocate(&self, blocks: usize) -> Result<Link, Fault> {
        let mut ids = Vec::with_capacity(blocks);
        while ids.len() < blocks {
            ids.push(self.pager.allocate().await?);
        }
        Ok(Link::new(ids).expect("a node fills at least one block"))
    }

    pub async fn rewrite(
        &self,
        old: &Link,
        parent: PageId,
        draft: P::Draft,
        version: Version,
    ) -> Result<Link, Fault> {
        let fill = self.fill(&draft, old.blocks());
        let link = match old.only() {
            Some(id) => {
                let replaced = self
                    .pager
                    .replace(fill.height, id, parent, draft, version)
                    .await?;
                Link::single(replaced)
            }
            None => {
                let link = self.allocate(old.blocks()).await?;
                self.pager
                    .write(Purpose::Commit, fill.height, &link, parent, draft)?;
                self.moved(version, old.first(), link.first());
                self.discard(fill.height, old, version)?;
                link
            }
        };
        self.pager.observe(Observation::Modified(fill));
        Ok(link)
    }

    fn fill(&self, draft: &P::Draft, blocks: usize) -> Fill {
        let node = Node::new(draft.bytes());
        let capacity = (blocks * self.pager.block_size()) as f64;
        Fill {
            height: node.height(),
            blocks,
            used: node.size() as f64 / capacity,
            stored: node.record_bytes() as f64 / capacity,
            records: node.tree().len(),
            record_bytes: node.record_bytes(),
        }
    }

    pub async fn empty_leaf(&self) -> Result<P::Draft, Fault> {
        let mut draft = self.pager.draft(1, LEAF_HEIGHT);
        self.pager.seal(&mut draft, None).await?;
        let mut node = NodeMut::format(draft.bytes_mut(), LEAF_HEIGHT, 0);
        TreeMut::build(node.space(), &[], Span::everything().bounds())
            .map_err(|overflow| self.overflowed(self.pager.block_size(), overflow))?;
        Ok(draft)
    }

    pub async fn write(&self, records: &Records, rebuild: &Rebuild) -> Result<Records, Fault> {
        let records: Vec<Record<'_>> = records.iter().collect();
        let kind = Kind::at_height(rebuild.height);
        let bounds = rebuild.span.bounds();
        let plans = Splitter::new(&self.pager, self.settings.slack, kind, &records, bounds)
            .plans(&self.host);
        let layout = Layout {
            records: &records,
            plans: &plans,
            bounds,
            kind,
        };
        let mut links = Records::default();
        let mut written = 0;
        let mut lower = layout.first_lower(&self.pager);
        for (index, plan) in plans.iter().enumerate() {
            let upper = layout.upper(&self.pager, index);
            let plan = layout.trimmed(plan);
            match plan.count {
                0 => links.push(Record::boundary(lower)),
                _ => {
                    let sheet = Sheet {
                        records: &records[plan.start..plan.end()],
                        bounds: Bounds {
                            lower: Record::boundary(lower),
                            upper: Record::boundary(upper),
                        },
                        placement: match (&rebuild.previous, plans.len() * plan.blocks) {
                            (Some(previous), 1) if previous.blocks() == 1 => {
                                Placement::Over(previous.first())
                            }
                            (Some(previous), _) if links.is_empty() => Placement::Instead(previous),
                            _ => Placement::New,
                        },
                        plan,
                    };
                    let link = self.write_sheet(sheet, rebuild).await?;
                    written += 1;
                    if written % PAGES_BETWEEN_YIELDS == 0 {
                        self.give_way().await?;
                    }
                    links.push(Record::new(lower, &link.to_value()));
                }
            }
            lower = upper;
        }
        Ok(links)
    }

    fn give_way(&self) -> Operation<()> {
        self.host
            .give_way(Priority::DEFAULT_YIELD)
            .unwrap_or_else(|| Box::pin(std::future::ready(Ok(()))))
    }

    async fn write_sheet(&self, sheet: Sheet<'_>, rebuild: &Rebuild) -> Result<Link, Fault> {
        let Sheet {
            records,
            bounds,
            plan,
            placement,
        } = sheet;
        let (height, version, parent) = (rebuild.height, rebuild.version, rebuild.parent);
        let domain = plan.domain();
        let mut draft = self.pager.draft(plan.blocks, height);
        self.pager.seal(&mut draft, domain).await?;
        let mut node = NodeMut::format(draft.bytes_mut(), height, plan.record_bytes);
        TreeMut::build(node.space(), records, bounds)
            .map_err(|overflow| self.overflowed(plan.capacity, overflow))?;
        self.pager.observe(Observation::Built(Fill {
            height,
            blocks: plan.blocks,
            used: plan.used_fraction(),
            stored: plan.stored_fraction(),
            records: plan.count,
            record_bytes: plan.record_bytes,
        }));
        let link = match placement {
            Placement::Over(id) => {
                let replaced = self
                    .pager
                    .replace(height, id, parent, draft, version)
                    .await?;
                Link::single(replaced)
            }
            Placement::Instead(_) | Placement::New => {
                if let Placement::Instead(previous) = placement {
                    self.discard(height, previous, version)?;
                }
                let link = self.allocate(plan.blocks).await?;
                self.pager
                    .write(Purpose::Commit, height, &link, parent, draft)?;
                link
            }
        };
        self.record(Written {
            id: link.first(),
            version,
            height,
            bounds,
            domain,
        });
        Ok(link)
    }

    fn record(&self, written: Written<'_>) {
        if let Some(witness) = &self.witness {
            witness.record(&self.host, &self.pager, written);
        }
    }
}

struct Layout<'a> {
    records: &'a [Record<'a>],
    plans: &'a [Plan],
    bounds: Bounds<'a>,
    kind: Kind,
}

impl<'a> Layout<'a> {
    fn first_lower(&self, pager: &impl Pager) -> &'a [u8] {
        let (lower, first) = (self.bounds.lower.key, self.records[0].key);
        let fits = |domain: Domain| pager.admits(domain, lower, crate::pager::KeyRole::Boundary);
        match self.plans[0].zone {
            Some(zone) if !fits(zone.domain) => match zone.domain == pager.default_domain() {
                true => first,
                false => &first[..zone.prefix],
            },
            _ => lower,
        }
    }

    fn upper(&self, pager: &impl Pager, index: usize) -> &'a [u8] {
        let plan = &self.plans[index];
        let upper = self.plain_upper(plan);
        match plan.zone {
            Some(zone) if upper != DB_END => {
                let next = self.zone_above(pager, index, upper);
                match next.domain != pager.default_domain() && next.domain != zone.domain {
                    true => next.prefix,
                    false => upper,
                }
            }
            _ => upper,
        }
    }

    fn plain_upper(&self, plan: &Plan) -> &'a [u8] {
        let shared = self.bounds.lower.shared_prefix(self.bounds.upper, 0);
        match (self.records.get(plan.end()), self.kind) {
            (None, _) => self.bounds.upper.key,
            (Some(next), Kind::Branch) => next.key,
            (Some(next), Kind::Leaf) => {
                let last = self.records[plan.end() - 1];
                &next.key[..=next.shared_prefix(last, shared)]
            }
        }
    }

    fn zone_above(&self, pager: &impl Pager, index: usize, upper: &'a [u8]) -> DomainPrefix<'a> {
        match self.plans.get(index + 1).map(|plan| (plan, plan.zone)) {
            Some((plan, Some(zone))) => DomainPrefix {
                domain: zone.domain,
                prefix: &self.records[plan.start].key[..zone.prefix],
            },
            _ => {
                let territory = pager.territory(upper);
                DomainPrefix {
                    domain: territory.domain,
                    prefix: &upper[..territory.prefix],
                }
            }
        }
    }

    fn trimmed(&self, plan: &Plan) -> Plan {
        let first = self.records[plan.start];
        match (self.kind, first.value) {
            (Kind::Branch, None) => plan.without_first(first),
            _ => plan.clone(),
        }
    }
}

struct DomainPrefix<'a> {
    domain: Domain,
    prefix: &'a [u8],
}
