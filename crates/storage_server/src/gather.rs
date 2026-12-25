use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use crustacean_storage::table::Order;

use crate::{
    clock::{Place, still_kept},
    scan::{Allowance, Query, Scan, Stored},
    visit::{Rows, Tray, Visit},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub rows: i32,
    pub bytes: i32,
}

impl Limits {
    pub fn order(&self) -> Order {
        match self.rows < 0 {
            true => Order::Descending,
            false => Order::Ascending,
        }
    }

    fn allowance(&self) -> Allowance {
        Allowance {
            rows: self.rows.unsigned_abs() as usize,
            bytes: i64::from(self.bytes),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Section {
    pub version: Version,
    pub range: KeyRange,
    pub limits: Limits,
    pub hidden_prefix: usize,
}

pub struct Gathered<T> {
    pub tray: T,
    pub left: Allowance,
}

impl<T: Tray> Gathered<T> {
    pub fn payload(&self) -> i64 {
        self.tray.rows().iter().map(payload).sum()
    }
}

fn payload(row: &impl Stored) -> i64 {
    (row.key().len() + row.value().len()) as i64
}

pub async fn gather<V: Visit>(
    visit: &V,
    section: &Section,
    parent: Option<&V::Span>,
) -> Result<Gathered<V::Tray>, Fault> {
    let Section { version, range, .. } = section;
    let order = section.limits.order();
    let mut scan = Scan::new(
        visit.window().at(*version),
        Query {
            range: range.clone(),
            order,
            allowance: section.limits.allowance(),
            hidden_prefix: section.hidden_prefix,
        },
    );
    let _span = visit.span(Place::Gather, parent);
    let mut tray = visit.tray(range, section.hidden_prefix);
    let mut volume = 0;
    while let Some(gap) = scan.wanted().cloned() {
        let allowance = scan.allowance();
        still_kept(visit, *version)
            .map_err(|_| Fault::violated("a scan continues at a kept version"))?;
        let stored = visit.stored_rows(&gap, order, allowance).await?;
        volume += visit.scanned(&stored, allowance);
        (stored.rows().len() <= allowance.rows)
            .then_some(())
            .ok_or_else(|| Fault::violated("the engine respects the row limit"))?;
        still_kept(visit, *version)?;
        tray.keep(&stored);
        scan.absorb(stored.rows(), stored.extent(), |run| {
            tray.receive(&stored, run);
        });
    }
    let left = scan.allowance();
    visit.gathered(range, volume, tray.rows().len());
    let last = tray.rows().last().map_or(1, |row| 24 + payload(row));
    (left.bytes + last > 0 || tray.rows().is_empty())
        .then_some(())
        .ok_or_else(|| Fault::violated("only the last row exceeds the byte limit"))?;
    tray.close(*version, left.extent());
    Ok(Gathered { tray, left })
}

pub fn is_sound(tray: &impl Tray, section: &Section) -> bool {
    let [begin, end] =
        [section.range.begin(), section.range.end()].map(|key| &key[section.hidden_prefix..]);
    tray.rows().len() <= section.limits.rows.unsigned_abs() as usize
        && tray
            .rows()
            .iter()
            .all(|row| begin <= row.key() && row.key() < end)
}
