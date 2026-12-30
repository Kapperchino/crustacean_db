use std::collections::BTreeMap;

use crate::{
    knob::{Kind, Knob, Reach, Shape, Value},
    table::KINDS,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Unknown,
    Unreadable,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Knobs(BTreeMap<&'static str, Value>);

fn known(name: &str) -> Option<(&'static str, Kind)> {
    let place = KINDS.binary_search_by(|(known, _)| (*known).cmp(name));
    place.ok().map(|place| KINDS[place])
}

pub fn kind_of(name: &str) -> Option<Kind> {
    known(name).map(|(_, kind)| kind)
}

impl Knobs {
    pub fn turn(&mut self, name: &str, text: &str) -> Result<(), Refusal> {
        let (name, kind) = known(name).ok_or(Refusal::Unknown)?;
        let value = kind.read(text).ok_or(Refusal::Unreadable)?;
        self.0.insert(name, value);
        Ok(())
    }

    fn chosen(&self, name: &str, reach: Reach) -> Option<&Value> {
        match reach {
            Reach::Settable => self.0.get(name),
            Reach::Fixed => None,
        }
    }

    pub fn get<T: Shape>(&self, knob: &Knob<T>) -> T {
        let chosen = self.chosen(knob.name, knob.reach).and_then(T::of);
        chosen.unwrap_or_else(|| {
            knob.derivation
                .map_or(knob.usual, |derivation| derivation(self))
        })
    }

    pub fn text(&self, knob: &Knob<&'static str>) -> String {
        match self.chosen(knob.name, knob.reach) {
            Some(Value::Text(text)) => text.clone(),
            _ => knob.usual.to_owned(),
        }
    }

    pub fn is_untouched(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        knob::Reading,
        table::{
            BG_DELTA_FILE_TARGET_BYTES, BG_SNAPSHOT_FILE_TARGET_BYTES, DERIVED,
            GLOBAL_TAG_THROTTLING, LOG_DIRECTORY, MAX_READ_TRANSACTION_LIFE_VERSIONS,
            MIN_BALANCE_TIME, SERVER_VERSIONS_PER_SECOND, STORAGE_COMMIT_BYTES,
            VERSIONS_PER_SECOND,
        },
    };

    fn turned(settings: &[(&str, &str)]) -> Knobs {
        let mut knobs = Knobs::default();
        settings
            .iter()
            .for_each(|(name, text)| knobs.turn(name, text).unwrap());
        knobs
    }

    #[test]
    fn derived_values_agree_with_the_original() {
        let knobs = Knobs::default();
        DERIVED.iter().for_each(|reading| match reading {
            Reading::Real(knob) => assert_eq!(knobs.get(knob), knob.usual, "{}", knob.name),
            Reading::Whole(knob) => assert_eq!(knobs.get(knob), knob.usual, "{}", knob.name),
            Reading::Switch(knob) => assert_eq!(knobs.get(knob), knob.usual, "{}", knob.name),
        });
    }

    #[test]
    fn a_derived_value_follows_its_source_unless_it_is_set_itself() {
        let source = ("bg_snapshot_file_target_bytes", "4000");
        let knobs = turned(&[source]);
        assert_eq!(knobs.get(&BG_SNAPSHOT_FILE_TARGET_BYTES), 4_000);
        assert_eq!(knobs.get(&BG_DELTA_FILE_TARGET_BYTES), 200);
        let knobs = turned(&[source, ("bg_delta_file_target_bytes", "7")]);
        assert_eq!(knobs.get(&BG_DELTA_FILE_TARGET_BYTES), 7);
    }

    #[test]
    fn values_are_read_as_the_original_reads_them() {
        let knobs = turned(&[
            ("storage_commit_bytes", "0x10"),
            ("min_balance_time", "1e-3"),
            ("global_tag_throttling", "0"),
            ("log_directory", "/logs"),
        ]);
        assert_eq!(knobs.get(&STORAGE_COMMIT_BYTES), 16);
        assert_eq!(knobs.get(&MIN_BALANCE_TIME), 0.001);
        assert!(!knobs.get(&GLOBAL_TAG_THROTTLING));
        assert_eq!(knobs.text(&LOG_DIRECTORY), "/logs");
        let mut knobs = Knobs::default();
        assert_eq!(knobs.turn("no_such_knob", "1"), Err(Refusal::Unknown));
        let flawed = [
            ("storage_commit_bytes", "3000000000"),
            ("storage_commit_bytes", "12x"),
            ("min_balance_time", "soon"),
            ("global_tag_throttling", "yes"),
        ];
        flawed.iter().for_each(|(name, text)| {
            assert_eq!(knobs.turn(name, text), Err(Refusal::Unreadable), "{text}");
        });
        assert!(knobs.is_untouched());
    }

    #[test]
    fn a_name_with_two_owners_changes_only_the_client() {
        let knobs = turned(&[("versions_per_second", "5")]);
        assert_eq!(knobs.get(&VERSIONS_PER_SECOND), 5);
        assert_eq!(knobs.get(&SERVER_VERSIONS_PER_SECOND), 1_000_000);
        assert_eq!(knobs.get(&MAX_READ_TRANSACTION_LIFE_VERSIONS), 5_000_000);
    }
}
