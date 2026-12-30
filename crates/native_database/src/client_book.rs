use std::collections::BTreeSet;

use crustacean_knobs::book::{Knobs, Refusal};

use crate::honoured::HONOURED;

const NAMES: &str = include_str!("client_knobs.txt");

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClientBook {
    knobs: Knobs,
    idle: BTreeSet<String>,
}

impl ClientBook {
    pub fn turn(&mut self, name: &str, text: &str) -> Result<(), Refusal> {
        let is_known = NAMES.lines().any(|known| known == name);
        is_known.then_some(()).ok_or(Refusal::Unknown)?;
        self.knobs.turn(name, text)?;
        if !HONOURED.contains(&name) {
            self.idle.insert(name.to_owned());
        }
        Ok(())
    }

    pub fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    pub fn idle(&self) -> impl Iterator<Item = &String> {
        self.idle.iter()
    }
}

#[cfg(test)]
mod tests {
    use crustacean_knobs::table;

    use super::*;

    #[test]
    fn only_settings_of_a_client_are_taken() {
        let mut book = ClientBook::default();
        assert_eq!(book.turn("reply_byte_limit", "1000"), Ok(()));
        assert_eq!(book.knobs().get(&table::REPLY_BYTE_LIMIT), 1_000);
        assert_eq!(book.turn("connection_monitor_timeout", "9"), Ok(()));
        assert_eq!(book.idle().count(), 0);
        assert_eq!(book.turn("run_loop_profiling_interval", "1"), Ok(()));
        assert!(book.idle().eq(["run_loop_profiling_interval"]));
        let of_a_server = book.turn("max_transactions_per_byte", "1");
        assert_eq!(of_a_server, Err(Refusal::Unknown));
        let unreadable = book.turn("reply_byte_limit", "many");
        assert_eq!(unreadable, Err(Refusal::Unreadable));
    }
}
