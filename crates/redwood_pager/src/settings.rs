use crate::disk::Storage;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Eviction {
    Usual,
    UpdatedFirst,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub path: String,
    pub storage: Storage,
    pub page_size: usize,
    pub extent_size: usize,
    pub cleanup_window: u64,
    pub cleanup_tolerance: f64,
    pub concurrent_extent_reads: i64,
    pub extent_read_size: usize,
    pub growth_pages: i64,
    pub io_slots: i32,
    pub io_weights: Vec<i32>,
    pub eviction: Eviction,
    pub eviction_attempts: u32,
}
