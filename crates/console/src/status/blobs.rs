use std::ffi::CStr;

use crustacean_backup::local_time::LocalTime;

use super::{Document, Mismatch};

const CLOCK: &CStr = c"%H:%M";
const DATE: &CStr = c"%m/%d/%y %H:%M:%S";
const MINUTE: f64 = 60.0;

pub fn write(out: &mut String, cluster: Document<'_>, now: f64) -> Result<(), Mismatch> {
    *out += "\n\nBlob Granules:";
    let granules: Document = cluster.get("blob_granules")?.unwrap_or_default();
    [
        ("\n  Number of Workers      - ", "number_of_blob_workers"),
        ("\n  Number of Key Ranges   - ", "number_of_key_ranges"),
    ]
    .iter()
    .try_for_each(|(title, path)| {
        let count: Option<i32> = granules.get(path)?;
        *out += &count.map_or_else(String::new, |count| format!("{title}{count}"));
        Ok(())
    })?;
    *out += &manifest(granules)?;
    *out += &log(granules)?;
    let restore: Document = cluster.get("blob_restore")?.unwrap_or_default();
    match restore.find("blob_full_restore_phase")? {
        None => Ok(()),
        Some(_) => {
            *out += "\n  Full Restore           - ";
            *out += &Restore::of(restore)?.described(now);
            Ok(())
        }
    }
}

fn time(seconds: i64, pattern: &CStr) -> String {
    LocalTime(seconds).formatted(pattern).unwrap_or_default()
}

fn manifest(granules: Document<'_>) -> Result<String, Mismatch> {
    let dumped: Option<i64> = granules.get("last_manifest_dump_ts")?;
    dumped.map_or(Ok(String::new()), |dumped| {
        let number = |path| granules.demand::<i64>(path);
        let epoch = number("last_manifest_epoch")?;
        let order = number("last_manifest_seq_no")?;
        Ok(match number("last_manifest_size_in_bytes")? {
            size @ 1.. => format!(
                "\n  Last Manifest          - {epoch}.{order} dumped at {}. Total {size} bytes.",
                time(dumped, CLOCK)
            ),
            _ => "\n  Last Manifest          - Not dumped yet".into(),
        })
    })
}

fn log(granules: Document<'_>) -> Result<String, Mismatch> {
    let place: Option<String> = granules.get("mutation_log_location")?;
    place.map_or(Ok(String::new()), |_| {
        let begin = granules.get::<i64>("mutation_log_begin_version");
        let end = granules.get::<i64>("mutation_log_end_version");
        let is_absent = begin == Ok(None) || end == Ok(None);
        match is_absent {
            true => Ok("\n  Restorable log version - N/A".into()),
            false => Ok(format!(
                "\n  Restorable log version - {} - {}",
                begin?.unwrap_or_default(),
                end?.unwrap_or_default()
            )),
        }
    })
}

struct Restore {
    phase: i32,
    progress: i32,
    error: String,
    started: i64,
    entered: i64,
}

impl Restore {
    fn of(restore: Document<'_>) -> Result<Self, Mismatch> {
        Ok(Self {
            progress: restore.demand("blob_full_restore_phase_progress")?,
            error: restore.demand("blob_full_restore_error")?,
            started: restore.demand("blob_full_restore_start_ts")?,
            entered: restore.demand("blob_full_restore_phase_start_ts")?,
            phase: restore.demand("blob_full_restore_phase")?,
        })
    }

    fn described(&self, now: f64) -> String {
        let clock = time(self.entered, CLOCK);
        let date = time(self.entered, DATE);
        match self.phase {
            0 => "Initializing".into(),
            1 => "Starting migrator".into(),
            2 => format!("Loading manifest. Started at {clock}"),
            3 => format!("Manifest is loaded at {clock}"),
            4 => format!(
                "Copying data {}%. Started at {clock}{}",
                self.progress,
                self.remaining(now)
            ),
            5 => format!("Applying mutation logs. Started at {clock}"),
            6 => format!(
                "Completed at {date}. Total {} minutes used",
                self.entered.wrapping_sub(self.started) as i32 / MINUTE as i32
            ),
            7 => format!("Aborted with fatal error at {date}. {}", self.error),
            _ => "Unexpected phase".into(),
        }
    }

    fn remaining(&self, now: f64) -> String {
        let left = f64::from(100_i32.wrapping_sub(self.progress)) * (now - self.entered as f64);
        let minutes = (left / f64::from(self.progress) / MINUTE) as i32;
        match (self.progress, minutes) {
            (..=0, _) => String::new(),
            (_, 2..) => format!(". ETA {minutes} minutes"),
            _ => ". ETA about one minute".into(),
        }
    }
}
