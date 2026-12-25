use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{event::Severity, fault::Fault, host::Operation};
use crustacean_storage_server::intake::{
    Brake, Contents, Horizon, Intake, Limits, Portion, Queue, Reach, Registration, Step, Trouble,
    take_update,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

#[repr(C)]
pub struct RawIntake {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawLimits {
    queue_bytes: i64,
    spare_bytes: i64,
    spare_versions: i64,
}

#[repr(C)]
struct RawQueue {
    bytes: i64,
    input: i64,
    version: i64,
    durable: i64,
    desired: i64,
    braked_input: i64,
    braked_durable: i64,
}

#[repr(C)]
struct RawHorizon {
    oldest: i64,
    desired: i64,
    first: i64,
    committed: i64,
    logged: i64,
    kept_versions: i64,
    primary: u32,
}

#[repr(C)]
struct RawPortion {
    bytes: i64,
    pause: f64,
}

const ENCRYPTED: u32 = 0;
const SETTLED: u32 = 1;

unsafe extern "C-unwind" {
    fn crustacean_storage_intake_drop(intake: *mut RawIntake);
    fn crustacean_storage_intake_limits(intake: *mut RawIntake) -> RawLimits;
    fn crustacean_storage_intake_queue(intake: *mut RawIntake) -> RawQueue;
    fn crustacean_storage_intake_fall_behind(intake: *mut RawIntake);
    fn crustacean_storage_intake_release_brake(intake: *mut RawIntake, input: i64, durable: i64);
    fn crustacean_storage_intake_delays(intake: *mut RawIntake) -> u32;
    fn crustacean_storage_intake_stay_stuck(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_held_up(intake: *mut RawIntake) -> u32;
    fn crustacean_storage_intake_sample_fits(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_open_cursor(intake: *mut RawIntake);
    fn crustacean_storage_intake_more(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_exhausted(intake: *mut RawIntake) -> u32;
    fn crustacean_storage_intake_popped(intake: *mut RawIntake) -> i64;
    fn crustacean_storage_intake_acknowledge(intake: *mut RawIntake) -> Outcome;
    fn crustacean_storage_intake_took(intake: *mut RawIntake, step: Step, seconds: f64);
    fn crustacean_storage_intake_lock(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_hold(intake: *mut RawIntake);
    fn crustacean_storage_intake_last_balanced(intake: *mut RawIntake) -> u64;
    fn crustacean_storage_intake_prepare(intake: *mut RawIntake);
    fn crustacean_storage_intake_epoch(intake: *mut RawIntake) -> u64;
    fn crustacean_storage_intake_collect(intake: *mut RawIntake, contents: *mut u32) -> Outcome;
    fn crustacean_storage_intake_find_keys(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_adopt_keys(intake: *mut RawIntake);
    fn crustacean_storage_intake_finish_fetches(intake: *mut RawIntake);
    fn crustacean_storage_intake_read_eagerly(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_start_over(intake: *mut RawIntake);
    fn crustacean_storage_intake_start_applying(intake: *mut RawIntake) -> Outcome;
    fn crustacean_storage_intake_portion(intake: *mut RawIntake) -> RawPortion;
    fn crustacean_storage_intake_changes(intake: *mut RawIntake) -> usize;
    fn crustacean_storage_intake_mutations(intake: *mut RawIntake, change: usize) -> usize;
    fn crustacean_storage_intake_apply_fetched(
        intake: *mut RawIntake,
        change: usize,
        mutation: usize,
        bytes: *mut i64,
    ) -> Outcome;
    fn crustacean_storage_intake_start_messages(intake: *mut RawIntake);
    fn crustacean_storage_intake_message(intake: *mut RawIntake) -> i64;
    fn crustacean_storage_intake_open_version(intake: *mut RawIntake);
    fn crustacean_storage_intake_apply_message(
        intake: *mut RawIntake,
        version: i64,
        bytes: *mut i64,
    ) -> Outcome;
    fn crustacean_storage_intake_skip_message(intake: *mut RawIntake);
    fn crustacean_storage_intake_apply_generated(intake: *mut RawIntake, version: i64) -> Outcome;
    fn crustacean_storage_intake_close_feeds(intake: *mut RawIntake, version: i64);
    fn crustacean_storage_intake_last_with_data(intake: *mut RawIntake, version: i64);
    fn crustacean_storage_intake_end_of_messages(intake: *mut RawIntake) -> i64;
    fn crustacean_storage_intake_applied(intake: *mut RawIntake) -> i64;
    fn crustacean_storage_intake_finish_applying(intake: *mut RawIntake);
    fn crustacean_storage_intake_publish(intake: *mut RawIntake, version: i64) -> Outcome;
    fn crustacean_storage_intake_horizon(intake: *mut RawIntake) -> RawHorizon;
    fn crustacean_storage_intake_retain_from(intake: *mut RawIntake, version: i64);
    fn crustacean_storage_intake_check(intake: *mut RawIntake) -> Outcome;
    fn crustacean_storage_intake_registers(intake: *mut RawIntake) -> u32;
    fn crustacean_storage_intake_register(intake: *mut RawIntake) -> *mut RawOperation;
    fn crustacean_storage_intake_finish(intake: *mut RawIntake) -> Outcome;
    fn crustacean_storage_intake_succeeded(intake: *mut RawIntake, seconds: f64);
    fn crustacean_storage_intake_failed(intake: *mut RawIntake, outcome: Outcome, grave: u32);
    fn crustacean_storage_intake_became_durable(intake: *mut RawIntake) -> *mut RawOperation;
}

struct FlowIntake {
    intake: NonNull<RawIntake>,
    host: FlowHost,
}

impl FlowIntake {
    fn raw(&self) -> *mut RawIntake {
        self.intake.as_ptr()
    }
}

impl Drop for FlowIntake {
    fn drop(&mut self) {
        unsafe { crustacean_storage_intake_drop(self.raw()) };
    }
}

impl Intake for FlowIntake {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn limits(&self) -> Limits {
        let raw = unsafe { crustacean_storage_intake_limits(self.raw()) };
        Limits {
            queue_bytes: raw.queue_bytes,
            spare_bytes: raw.spare_bytes,
            spare_versions: raw.spare_versions,
        }
    }

    fn queue(&self) -> Queue {
        let raw = unsafe { crustacean_storage_intake_queue(self.raw()) };
        Queue {
            bytes: raw.bytes,
            input: raw.input,
            version: Version(raw.version),
            durable: Version(raw.durable),
            desired: Version(raw.desired),
            braked: Brake {
                input: raw.braked_input,
                durable: Version(raw.braked_durable),
            },
        }
    }

    fn fall_behind(&self) {
        unsafe { crustacean_storage_intake_fall_behind(self.raw()) };
    }

    fn release_brake(&self, brake: Brake) {
        unsafe {
            crustacean_storage_intake_release_brake(self.raw(), brake.input, brake.durable.0)
        };
    }

    fn trouble(&self) -> Trouble {
        match unsafe { crustacean_storage_intake_delays(self.raw()) } {
            0 => Trouble::None,
            _ => Trouble::Delays,
        }
    }

    fn stay_stuck(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_stay_stuck(self.raw()) })
    }

    fn is_held_up(&self) -> bool {
        unsafe { crustacean_storage_intake_held_up(self.raw()) != 0 }
    }

    fn sample_fits(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_intake_sample_fits(self.raw()) })
            .map(|change| finished(change.as_ptr()))
    }

    fn open_cursor(&self) {
        unsafe { crustacean_storage_intake_open_cursor(self.raw()) };
    }

    fn more(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_more(self.raw()) })
    }

    fn is_exhausted(&self) -> bool {
        unsafe { crustacean_storage_intake_exhausted(self.raw()) != 0 }
    }

    fn popped(&self) -> Version {
        Version(unsafe { crustacean_storage_intake_popped(self.raw()) })
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_acknowledge(self.raw()) }.finished()
    }

    fn took(&self, step: Step, seconds: f64) {
        unsafe { crustacean_storage_intake_took(self.raw(), step, seconds) };
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_lock(self.raw()) })
    }

    fn hold(&self) {
        unsafe { crustacean_storage_intake_hold(self.raw()) };
    }

    fn last_balanced(&self) -> u64 {
        unsafe { crustacean_storage_intake_last_balanced(self.raw()) }
    }

    fn prepare(&self) {
        unsafe { crustacean_storage_intake_prepare(self.raw()) };
    }

    fn epoch(&self) -> u64 {
        unsafe { crustacean_storage_intake_epoch(self.raw()) }
    }

    fn collect(&self) -> Result<Contents, Fault> {
        let mut contents = ENCRYPTED;
        unsafe { crustacean_storage_intake_collect(self.raw(), &mut contents) }.finished()?;
        Ok(match contents {
            ENCRYPTED => Contents::Encrypted,
            SETTLED => Contents::Settled,
            _ => Contents::Ordinary,
        })
    }

    fn find_keys(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_find_keys(self.raw()) })
    }

    fn adopt_keys(&self) {
        unsafe { crustacean_storage_intake_adopt_keys(self.raw()) };
    }

    fn finish_fetches(&self) {
        unsafe { crustacean_storage_intake_finish_fetches(self.raw()) };
    }

    fn read_eagerly(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_read_eagerly(self.raw()) })
    }

    fn start_over(&self) {
        unsafe { crustacean_storage_intake_start_over(self.raw()) };
    }

    fn start_applying(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_start_applying(self.raw()) }.finished()
    }

    fn portion(&self) -> Portion {
        let raw = unsafe { crustacean_storage_intake_portion(self.raw()) };
        Portion {
            bytes: raw.bytes,
            pause: raw.pause,
        }
    }

    fn changes(&self) -> usize {
        unsafe { crustacean_storage_intake_changes(self.raw()) }
    }

    fn mutations(&self, change: usize) -> usize {
        unsafe { crustacean_storage_intake_mutations(self.raw(), change) }
    }

    fn apply_fetched(&self, change: usize, mutation: usize) -> Result<i64, Fault> {
        let mut bytes = 0;
        unsafe {
            crustacean_storage_intake_apply_fetched(self.raw(), change, mutation, &mut bytes)
        }
        .finished()?;
        Ok(bytes)
    }

    fn start_messages(&self) {
        unsafe { crustacean_storage_intake_start_messages(self.raw()) };
    }

    fn message(&self) -> Option<Version> {
        Some(unsafe { crustacean_storage_intake_message(self.raw()) })
            .filter(|version| *version >= 0)
            .map(Version)
    }

    fn open_version(&self) {
        unsafe { crustacean_storage_intake_open_version(self.raw()) };
    }

    fn apply_message(&self, version: Version) -> Result<i64, Fault> {
        let mut bytes = 0;
        unsafe { crustacean_storage_intake_apply_message(self.raw(), version.0, &mut bytes) }
            .finished()?;
        Ok(bytes)
    }

    fn skip_message(&self) {
        unsafe { crustacean_storage_intake_skip_message(self.raw()) };
    }

    fn apply_generated(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_apply_generated(self.raw(), version.0) }.finished()
    }

    fn close_feeds(&self, version: Version) {
        unsafe { crustacean_storage_intake_close_feeds(self.raw(), version.0) };
    }

    fn last_with_data(&self, version: Version) {
        unsafe { crustacean_storage_intake_last_with_data(self.raw(), version.0) };
    }

    fn end_of_messages(&self) -> Version {
        Version(unsafe { crustacean_storage_intake_end_of_messages(self.raw()) })
    }

    fn applied(&self) -> Version {
        Version(unsafe { crustacean_storage_intake_applied(self.raw()) })
    }

    fn finish_applying(&self) {
        unsafe { crustacean_storage_intake_finish_applying(self.raw()) };
    }

    fn publish(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_publish(self.raw(), version.0) }.finished()
    }

    fn horizon(&self) -> Horizon {
        let raw = unsafe { crustacean_storage_intake_horizon(self.raw()) };
        Horizon {
            oldest: Version(raw.oldest),
            desired: Version(raw.desired),
            first: Version(raw.first),
            committed: Version(raw.committed),
            logged: Version(raw.logged),
            reach: match raw.primary {
                0 => Reach::Local,
                _ => Reach::Primary,
            },
            kept_versions: raw.kept_versions,
        }
    }

    fn retain_from(&self, version: Version) {
        unsafe { crustacean_storage_intake_retain_from(self.raw(), version.0) };
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_check(self.raw()) }.finished()
    }

    fn registration(&self) -> Registration {
        match unsafe { crustacean_storage_intake_registers(self.raw()) } {
            0 => Registration::Done,
            _ => Registration::Open,
        }
    }

    fn register(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_register(self.raw()) })
    }

    fn finish(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_intake_finish(self.raw()) }.finished()
    }

    fn succeeded(&self, seconds: f64) {
        unsafe { crustacean_storage_intake_succeeded(self.raw(), seconds) };
    }

    fn failed(&self, fault: Fault, severity: Severity) {
        let grave = u32::from(severity == Severity::Error);
        unsafe { crustacean_storage_intake_failed(self.raw(), Outcome::from(fault), grave) };
    }

    fn became_durable(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_intake_became_durable(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_intake_run(
    intake: NonNull<RawIntake>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let intake = FlowIntake {
        intake,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run(take_update(intake))
}
