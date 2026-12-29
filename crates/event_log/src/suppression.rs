use std::collections::BTreeMap;

const MOST_KINDS: usize = 10_000;

#[derive(Default)]
struct Quiet {
    until: f64,
    skipped: i64,
}

#[derive(Default)]
pub struct Suppression(BTreeMap<String, Quiet>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    Skipped,
    Written { skipped: i64 },
}

impl Suppression {
    pub fn is_full(&self) -> bool {
        self.0.len() >= MOST_KINDS
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }

    pub fn ask(&mut self, kind: &str, now: f64, seconds: f64) -> Permission {
        let is_new = !self.0.contains_key(kind);
        let quiet = self.0.entry(kind.to_owned()).or_default();
        match is_new || quiet.until <= now {
            true => {
                quiet.until = now + seconds;
                let skipped = std::mem::take(&mut quiet.skipped);
                Permission::Written { skipped }
            }
            false => {
                quiet.skipped += 1;
                Permission::Skipped
            }
        }
    }
}
