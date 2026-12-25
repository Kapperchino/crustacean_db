use bytes::Bytes;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Province {
    pub data_center: Bytes,
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rearrangement {
    Unneeded,
    Priorities(Vec<i32>),
}

impl Province {
    fn forced_priority(&self, home: &Bytes) -> i32 {
        match (self.data_center == *home, self.priority) {
            (true, ..0) => 1,
            (false, 0..) => -1,
            (_, priority) => priority,
        }
    }
}

impl Rearrangement {
    pub fn around(home: &Bytes, provinces: &[Province]) -> Self {
        let forced: Vec<i32> = provinces
            .iter()
            .map(|province| province.forced_priority(home))
            .collect();
        let known = provinces.iter().map(|province| province.priority);
        match known.eq(forced.iter().copied()) {
            true => Self::Unneeded,
            false => Self::Priorities(forced),
        }
    }
}
