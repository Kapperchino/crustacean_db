use std::{cell::RefCell, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    estate::{Estate, Kinship, Layout, Lot, Shard, Survey},
    feed_copy::Custody,
    shard_assignment::{Difference, Fetching},
};

pub struct Frontier<A, M> {
    range: KeyRange,
    survey: RefCell<Option<Survey<A, M>>>,
}

impl<A, M> Frontier<A, M> {
    pub fn around(range: KeyRange) -> Self {
        Self {
            range,
            survey: RefCell::default(),
        }
    }

    pub fn range(&self) -> &KeyRange {
        &self.range
    }

    pub fn survey<H: Host>(&self, estate: &Estate<H, A, M>) -> usize {
        let survey = estate.survey(&self.range);
        let count = survey.pieces.len();
        self.survey.replace(Some(survey));
        count
    }

    pub fn piece_range(&self, index: usize) -> Result<KeyRange, Fault> {
        let survey = self.survey.borrow();
        let piece = survey
            .as_ref()
            .and_then(|survey| survey.pieces.get(index))
            .map(|piece| piece.range.clone());
        piece.ok_or_else(|| Fault::violated("a piece was surveyed"))
    }

    pub fn piece_shard(&self, index: usize) -> Option<Rc<Shard<A, M>>> {
        let survey = self.survey.borrow();
        survey.as_ref()?.pieces.get(index)?.shard.clone()
    }

    pub fn piece_extent(&self, index: usize) -> Difference {
        match self.piece_range(index) {
            Ok(range) if range == self.range => Difference::Same,
            _ => Difference::Different,
        }
    }

    pub fn check_piece(&self, index: usize) -> Result<(), Fault> {
        match self.piece_extent(index) {
            Difference::Same => Ok(()),
            Difference::Different => Err(Fault::violated("only the reassigned range is replaced")),
        }
    }

    pub fn first_different<H: Host>(
        &self,
        estate: &Estate<H, A, M>,
        custody: Custody,
    ) -> Option<Lot<A, M>> {
        let mut lots = estate.within(&self.range).into_iter();
        lots.find(|lot| lot.shard.is_assigned() != (custody == Custody::Kept))
    }

    pub fn fetching<H: Host>(estate: &Estate<H, A, M>, range: &KeyRange) -> Fetching {
        let lot = estate.at(range.begin());
        match lot.is_some_and(|lot| lot.shard.is_assigned() && lot.shard.range == *range) {
            true => Fetching::Underway,
            false => Fetching::Missing,
        }
    }

    pub fn merge<H: Host>(
        &self,
        estate: &Estate<H, A, M>,
        layout: Layout,
        kinship: Kinship,
    ) -> Result<(), Fault> {
        let affected = self.survey.borrow().as_ref().and_then(Survey::extent);
        let affected = affected.ok_or_else(|| Fault::violated("a reassignment has pieces"))?;
        estate.merge(layout, kinship, &affected)
    }

    pub fn release(&self) {
        let survey = self.survey.take();
        drop(survey);
    }
}
