use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
};

use crate::{
    locality::Label,
    worker::{Worker, WorkerId},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Seat {
    Elsewhere,
    WithController,
}

impl Seat {
    pub fn of(worker: &Worker, controller: Label) -> Self {
        match worker.data_center() == controller {
            true => Self::WithController,
            false => Self::Elsewhere,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Stuck,
    Seated,
    SeatedLast,
}

type Shelves<'s, 'a> = BTreeMap<Label<'a>, Vec<&'s Worker<'a>>>;

#[derive(Clone, Debug)]
pub struct Team<'s, 'a> {
    size: usize,
    members: BTreeMap<WorkerId, &'s Worker<'a>>,
}

#[derive(Default)]
struct FieldLoad {
    workers: i32,
    seat: Option<Seat>,
}

#[derive(Default)]
struct ZoneLoad<'a> {
    workers: i32,
    field: Label<'a>,
}

impl<'s, 'a> Team<'s, 'a> {
    pub fn of_at_most(size: usize) -> Self {
        Self {
            size,
            members: BTreeMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.len() >= self.size
    }

    pub fn has_room_for(&self, workers: usize) -> bool {
        self.len() + workers <= self.size
    }

    pub fn seat(&mut self, worker: &'s Worker<'a>) {
        self.members.entry(worker.id).or_insert(worker);
    }

    pub fn members(&self) -> Vec<&'s Worker<'a>> {
        self.members.values().copied().collect()
    }

    pub fn fill_least_used_zones(&mut self, workers: &[&'s Worker<'a>]) {
        let mut shelves = Shelves::new();
        workers
            .iter()
            .for_each(|worker| shelves.entry(worker.zone()).or_default().push(worker));
        let mut loads: BTreeMap<Label, i32> = shelves.keys().map(|zone| (*zone, 0)).collect();
        self.members
            .values()
            .for_each(|worker| *loads.entry(worker.zone()).or_default() += 1);
        let mut zones: BinaryHeap<_> = loads
            .into_iter()
            .map(|(zone, load)| Reverse((load, zone)))
            .collect();
        while !self.is_full()
            && let Some(Reverse((load, zone))) = zones.pop()
        {
            let progress = self.seat_from(shelves.entry(zone).or_default());
            zones.extend((progress == Progress::Seated).then_some(Reverse((load + 1, zone))));
        }
    }

    pub fn fill_least_used_fields(
        &mut self,
        field: &[u8],
        workers: &[&'s Worker<'a>],
        controller: Label,
    ) {
        let mut fields: BTreeMap<Label, FieldLoad> = BTreeMap::new();
        let mut zones: BTreeMap<Label, ZoneLoad> = BTreeMap::new();
        self.members.values().for_each(|worker| {
            let label = worker.locality.label(field);
            let load = fields.entry(label).or_default();
            load.workers += 1;
            load.seat = Some(Seat::of(worker, controller));
            let zone = zones.entry(worker.zone()).or_default();
            zone.workers += 1;
            zone.field = label;
        });
        let mut shelves = Shelves::new();
        workers.iter().for_each(|worker| {
            let label = worker.locality.label(field);
            if fields.contains_key(&label) {
                shelves.entry(worker.zone()).or_default().push(worker);
                zones.entry(worker.zone()).or_default().field = label;
            }
        });
        let mut queues: BTreeMap<Label, BinaryHeap<Reverse<(i32, Label)>>> = BTreeMap::new();
        zones.into_iter().for_each(|(zone, load)| {
            queues
                .entry(load.field)
                .or_default()
                .push(Reverse((load.workers, zone)));
        });
        let mut waiting: BinaryHeap<_> = fields
            .into_iter()
            .map(|(label, load)| Reverse((load.workers, load.seat, label)))
            .collect();
        while !self.is_full()
            && let Some(Reverse((load, seat, label))) = waiting.pop()
        {
            let progress = self.seat_from_zones(queues.entry(label).or_default(), &mut shelves);
            waiting.extend((progress != Progress::Stuck).then_some(Reverse((
                load + 1,
                seat,
                label,
            ))));
        }
    }

    fn seat_from_zones(
        &mut self,
        zones: &mut BinaryHeap<Reverse<(i32, Label<'a>)>>,
        shelves: &mut Shelves<'s, 'a>,
    ) -> Progress {
        let mut progress = Progress::Stuck;
        while progress == Progress::Stuck
            && let Some(Reverse((load, zone))) = zones.pop()
        {
            progress = self.seat_from(shelves.entry(zone).or_default());
            zones.extend((progress == Progress::Seated).then_some(Reverse((load + 1, zone))));
        }
        progress
    }

    fn seat_from(&mut self, shelf: &mut Vec<&'s Worker<'a>>) -> Progress {
        let mut progress = Progress::Stuck;
        while progress == Progress::Stuck
            && let Some(worker) = shelf.pop()
        {
            progress = match (self.members.insert(worker.id, worker), shelf.is_empty()) {
                (Some(_), _) => Progress::Stuck,
                (None, true) => Progress::SeatedLast,
                (None, false) => Progress::Seated,
            };
        }
        progress
    }
}
