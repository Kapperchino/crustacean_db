use std::ptr::NonNull;

use crustacean_commit_proxy::{
    batch::{
        Batch, BatchDesk, Domain, Encryption, Measure, Milestone, Phase, Queue,
        answering::{Answering, Curiosity, Identity, Refusal},
        commit,
        effects::{
            Awareness, Content, Coordinators, Effects, Lock, Opening, Place, Reach, Recovery,
            Requirement, RestartStage, Standing, Tenancy,
        },
        logging::Logging,
        processing::{Pace, Processing},
        queueing::{Lead, QueueRule, Queueing, Refusals, ResetRule},
        resolving::{Headers, Resolving},
        writing::{Backup, Envelope, Interest, Kind, Picked, Space, Tail, Writing, Written},
    },
    pipeline::{Announcement, Room},
    ruling::Ruling,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawBatch {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawQueueRule {
    reset: ResetRule,
    longest_wait: f64,
    may_refuse: i32,
}

#[repr(C)]
struct RawVerdict {
    outcome: Outcome,
    is_set: i32,
}

impl RawVerdict {
    fn decide<T>(self, set: T, clear: T) -> Result<T, Fault> {
        self.outcome
            .finished()
            .map(|()| flagged(self.is_set, set, clear))
    }
}

#[repr(C)]
struct RawPicked {
    kind: i32,
    is_sealed: i32,
    is_system: i32,
    bytes: i64,
}

impl From<RawPicked> for Picked {
    fn from(raw: RawPicked) -> Self {
        Self {
            kind: match raw.kind {
                0 => Kind::Nothing,
                1 => Kind::Point,
                _ => Kind::Range,
            },
            envelope: flagged(raw.is_sealed, Envelope::Sealed, Envelope::Open),
            space: flagged(raw.is_system, Space::System, Space::Data),
            bytes: raw.bytes,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_commit_batch_drop(batch: *mut RawBatch);
    fn crustacean_commit_batch_size(batch: *mut RawBatch) -> usize;
    fn crustacean_commit_batch_encryption(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_tenant(batch: *mut RawBatch, transaction: usize) -> Domain;
    fn crustacean_commit_batch_begin(batch: *mut RawBatch, phase: Phase);
    fn crustacean_commit_batch_end(batch: *mut RawBatch);
    fn crustacean_commit_batch_mark(batch: *mut RawBatch, milestone: Milestone);
    fn crustacean_commit_batch_measure(batch: *mut RawBatch, measure: Measure, seconds: f64);
    fn crustacean_commit_batch_behind(batch: *mut RawBatch, queue: Queue) -> i64;
    fn crustacean_commit_batch_turn(batch: *mut RawBatch, queue: Queue) -> *mut RawOperation;
    fn crustacean_commit_batch_release_memory(batch: *mut RawBatch);
    fn crustacean_commit_batch_open(batch: *mut RawBatch);
    fn crustacean_commit_batch_queue_rule(batch: *mut RawBatch) -> RawQueueRule;
    fn crustacean_commit_batch_last_master_reset(batch: *mut RawBatch) -> f64;
    fn crustacean_commit_batch_reset_master(batch: *mut RawBatch);
    fn crustacean_commit_batch_lead(batch: *mut RawBatch, transaction: usize) -> i32;
    fn crustacean_commit_batch_refuse(batch: *mut RawBatch, waited: f64);
    fn crustacean_commit_batch_answer_refused(batch: *mut RawBatch);
    fn crustacean_commit_batch_time_release(batch: *mut RawBatch);
    fn crustacean_commit_batch_ask_version(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_adopt_version(batch: *mut RawBatch);
    fn crustacean_commit_batch_resolver_reset_rule(batch: *mut RawBatch) -> ResetRule;
    fn crustacean_commit_batch_last_resolver_reset(batch: *mut RawBatch) -> f64;
    fn crustacean_commit_batch_reset_resolvers(batch: *mut RawBatch);
    fn crustacean_commit_batch_ask_resolvers(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_has_authenticated_headers(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_ask_ciphers(batch: *mut RawBatch, domains: Items<Domain>);
    fn crustacean_commit_batch_release_versions_later(batch: *mut RawBatch);
    fn crustacean_commit_batch_rulings(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_ciphers(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_resolvers(batch: *mut RawBatch) -> usize;
    fn crustacean_commit_batch_versions(batch: *mut RawBatch, resolver: usize) -> usize;
    fn crustacean_commit_batch_transactions_at(
        batch: *mut RawBatch,
        resolver: usize,
        version: usize,
    ) -> usize;
    fn crustacean_commit_batch_is_committed_by(
        batch: *mut RawBatch,
        resolver: usize,
        place: Place,
    ) -> i32;
    fn crustacean_commit_batch_is_foreign_filled(batch: *mut RawBatch, place: Place) -> i32;
    fn crustacean_commit_batch_requires_tenants(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_check_foreign_tenants(
        batch: *mut RawBatch,
        place: Place,
    ) -> RawVerdict;
    fn crustacean_commit_batch_apply_foreign(batch: *mut RawBatch, place: Place) -> RawVerdict;
    fn crustacean_commit_batch_keep_store_commit(batch: *mut RawBatch);
    fn crustacean_commit_batch_restart_store(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_combine_rulings(batch: *mut RawBatch) -> RawVerdict;
    fn crustacean_commit_batch_requires_system_keys(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_reaches_system_keys(batch: *mut RawBatch, transaction: usize)
    -> i32;
    fn crustacean_commit_batch_ruling(batch: *mut RawBatch, transaction: usize) -> u8;
    fn crustacean_commit_batch_overrule(batch: *mut RawBatch, transaction: usize, ruling: u8);
    fn crustacean_commit_batch_is_lock_aware(batch: *mut RawBatch, transaction: usize) -> i32;
    fn crustacean_commit_batch_standing(batch: *mut RawBatch, tenant: Domain) -> i32;
    fn crustacean_commit_batch_report_unknown(batch: *mut RawBatch, tenant: Domain);
    fn crustacean_commit_batch_note_writer(batch: *mut RawBatch, tenant: Domain);
    fn crustacean_commit_batch_split_raw_access(
        batch: *mut RawBatch,
        transaction: usize,
    ) -> Outcome;
    fn crustacean_commit_batch_refuse_access(
        batch: *mut RawBatch,
        transaction: usize,
        fault: Outcome,
    );
    fn crustacean_commit_batch_apply_own(batch: *mut RawBatch, transaction: usize) -> RawVerdict;
    fn crustacean_commit_batch_report_restart(batch: *mut RawBatch, stage: RestartStage);
    fn crustacean_commit_batch_adopt_private_mutations(batch: *mut RawBatch);
    fn crustacean_commit_batch_finish_effects(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_changes_coordinators(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_change_coordinators(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_missing_domains(batch: *mut RawBatch, visitor: Collector<Domain>);
    fn crustacean_commit_batch_ask_missing_ciphers(
        batch: *mut RawBatch,
        domains: Items<Domain>,
    ) -> *mut RawOperation;
    fn crustacean_commit_batch_longest_breath(batch: *mut RawBatch) -> i64;
    fn crustacean_commit_batch_mutations(batch: *mut RawBatch, transaction: usize) -> usize;
    fn crustacean_commit_batch_open_transaction(
        batch: *mut RawBatch,
        transaction: usize,
    ) -> Outcome;
    fn crustacean_commit_batch_pick(
        batch: *mut RawBatch,
        transaction: usize,
        position: usize,
    ) -> RawPicked;
    fn crustacean_commit_batch_check_picked(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_address(batch: *mut RawBatch);
    fn crustacean_commit_batch_charge(batch: *mut RawBatch, transaction: usize, position: usize);
    fn crustacean_commit_batch_close_transaction(batch: *mut RawBatch, transaction: usize);
    fn crustacean_commit_batch_write_open(batch: *mut RawBatch);
    fn crustacean_commit_batch_check_sealed(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_write_sealed(batch: *mut RawBatch);
    fn crustacean_commit_batch_domain(batch: *mut RawBatch) -> Domain;
    fn crustacean_commit_batch_seal(batch: *mut RawBatch, domain: Domain) -> Outcome;
    fn crustacean_commit_batch_is_backed_up(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_interests_backup(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_back_up_whole(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_back_up_clips(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_backup_logs(batch: *mut RawBatch) -> usize;
    fn crustacean_commit_batch_begin_backup_logs(batch: *mut RawBatch);
    fn crustacean_commit_batch_open_backup_log(batch: *mut RawBatch);
    fn crustacean_commit_batch_has_backup_block(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_copy_backup_block(batch: *mut RawBatch) -> i64;
    fn crustacean_commit_batch_close_backup_log(batch: *mut RawBatch);
    fn crustacean_commit_batch_add_idempotency_ids(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_expired_ids(batch: *mut RawBatch) -> usize;
    fn crustacean_commit_batch_pick_expired(batch: *mut RawBatch, position: usize) -> RawPicked;
    fn crustacean_commit_batch_forget_expired(batch: *mut RawBatch);
    fn crustacean_commit_batch_finish_writing(batch: *mut RawBatch, written: Written);
    fn crustacean_commit_batch_begin_processing(batch: *mut RawBatch);
    fn crustacean_commit_batch_start_counting(batch: *mut RawBatch);
    fn crustacean_commit_batch_opening(batch: *mut RawBatch) -> RawVerdict;
    fn crustacean_commit_batch_is_crowded(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_begin_waiting(batch: *mut RawBatch);
    fn crustacean_commit_batch_finish_waiting(batch: *mut RawBatch);
    fn crustacean_commit_batch_committed_enough(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_proxies_changed(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_ask_committed_version(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_adopt_committed_version(batch: *mut RawBatch);
    fn crustacean_commit_batch_spin_delay(batch: *mut RawBatch) -> f64;
    fn crustacean_commit_batch_take_state_messages(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_push(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_release_logging(batch: *mut RawBatch);
    fn crustacean_commit_batch_pace(batch: *mut RawBatch, spent: f64) -> Pace;
    fn crustacean_commit_batch_learn(batch: *mut RawBatch, pace: Pace) -> f64;
    fn crustacean_commit_batch_report_slow(batch: *mut RawBatch, pace: Pace, learned: f64);
    fn crustacean_commit_batch_logged(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_overtaken(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_adopt_known_committed(batch: *mut RawBatch);
    fn crustacean_commit_batch_note_latency(batch: *mut RawBatch);
    fn crustacean_commit_batch_pop_state_messages(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_confirm_version(batch: *mut RawBatch);
    fn crustacean_commit_batch_acknowledge_store(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_needs_announcement(batch: *mut RawBatch) -> i32;
    fn crustacean_commit_batch_announce(batch: *mut RawBatch) -> *mut RawOperation;
    fn crustacean_commit_batch_advance_committed(batch: *mut RawBatch) -> Outcome;
    fn crustacean_commit_batch_begin_answers(batch: *mut RawBatch);
    fn crustacean_commit_batch_is_repeatable(batch: *mut RawBatch, transaction: usize) -> i32;
    fn crustacean_commit_batch_wants_conflicts(batch: *mut RawBatch, transaction: usize) -> i32;
    fn crustacean_commit_batch_answer_committed(batch: *mut RawBatch, transaction: usize);
    fn crustacean_commit_batch_answer_conflicts(
        batch: *mut RawBatch,
        transaction: usize,
    ) -> Outcome;
    fn crustacean_commit_batch_refuse_commit(
        batch: *mut RawBatch,
        transaction: usize,
        refusal: Refusal,
    );
    fn crustacean_commit_batch_check_answered(batch: *mut RawBatch, transaction: usize) -> Outcome;
    fn crustacean_commit_batch_record_latency(batch: *mut RawBatch, transaction: usize, ended: f64);
    fn crustacean_commit_batch_expect_ids(batch: *mut RawBatch, page: u8, count: i16);
    fn crustacean_commit_batch_count_answers(batch: *mut RawBatch, committed: usize);
    fn crustacean_commit_batch_since_coalesced(batch: *mut RawBatch) -> f64;
    fn crustacean_commit_batch_coalesce_interval(batch: *mut RawBatch) -> f64;
    fn crustacean_commit_batch_regions(batch: *mut RawBatch) -> usize;
    fn crustacean_commit_batch_coalesce(batch: *mut RawBatch);
    fn crustacean_commit_batch_report_regions(batch: *mut RawBatch);
    fn crustacean_commit_batch_adapt_interval(batch: *mut RawBatch);
    fn crustacean_commit_batch_released(batch: *mut RawBatch) -> *mut RawOperation;
}

struct FlowBatch {
    batch: NonNull<RawBatch>,
    host: FlowHost,
}

impl FlowBatch {
    fn raw(&self) -> *mut RawBatch {
        self.batch.as_ptr()
    }
}

impl Drop for FlowBatch {
    fn drop(&mut self) {
        unsafe { crustacean_commit_batch_drop(self.raw()) };
    }
}

impl BatchDesk for FlowBatch {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn size(&self) -> usize {
        unsafe { crustacean_commit_batch_size(self.raw()) }
    }

    fn encryption(&self) -> Encryption {
        match unsafe { crustacean_commit_batch_encryption(self.raw()) } {
            0 => Encryption::Disabled,
            1 => Encryption::DomainAware,
            _ => Encryption::ClusterAware,
        }
    }

    fn tenant(&self, transaction: usize) -> Option<Domain> {
        Some(unsafe { crustacean_commit_batch_tenant(self.raw(), transaction) })
            .filter(|tenant| *tenant != Domain::UNKNOWN)
    }

    fn begin(&self, phase: Phase) {
        unsafe { crustacean_commit_batch_begin(self.raw(), phase) };
    }

    fn end(&self) {
        unsafe { crustacean_commit_batch_end(self.raw()) };
    }

    fn mark(&self, milestone: Milestone) {
        unsafe { crustacean_commit_batch_mark(self.raw(), milestone) };
    }

    fn measure(&self, measure: Measure, seconds: f64) {
        unsafe { crustacean_commit_batch_measure(self.raw(), measure, seconds) };
    }

    fn behind(&self, queue: Queue) -> i64 {
        unsafe { crustacean_commit_batch_behind(self.raw(), queue) }
    }

    fn turn(&self, queue: Queue) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_turn(self.raw(), queue) })
    }

    fn release_memory(&self) {
        unsafe { crustacean_commit_batch_release_memory(self.raw()) };
    }
}

impl Batch for FlowBatch {
    fn open(&self) {
        unsafe { crustacean_commit_batch_open(self.raw()) };
    }
}

impl Queueing for FlowBatch {
    fn queue_rule(&self) -> QueueRule {
        let raw = unsafe { crustacean_commit_batch_queue_rule(self.raw()) };
        QueueRule {
            reset: raw.reset,
            longest_wait: raw.longest_wait,
            refusals: flagged(raw.may_refuse, Refusals::Allowed, Refusals::Forbidden),
        }
    }

    fn last_master_reset(&self) -> f64 {
        unsafe { crustacean_commit_batch_last_master_reset(self.raw()) }
    }

    fn reset_master(&self) {
        unsafe { crustacean_commit_batch_reset_master(self.raw()) };
    }

    fn lead(&self, transaction: usize) -> Lead {
        match unsafe { crustacean_commit_batch_lead(self.raw(), transaction) } {
            0 => Lead::Nothing,
            1 => Lead::SystemKey,
            2 => Lead::Blind,
            3 => Lead::Checked,
            _ => Lead::Tenant,
        }
    }

    fn refuse(&self, waited: f64) {
        unsafe { crustacean_commit_batch_refuse(self.raw(), waited) };
    }

    fn answer_refused(&self) {
        unsafe { crustacean_commit_batch_answer_refused(self.raw()) };
    }

    fn time_release(&self) {
        unsafe { crustacean_commit_batch_time_release(self.raw()) };
    }

    fn ask_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_ask_version(self.raw()) })
    }

    fn adopt_version(&self) {
        unsafe { crustacean_commit_batch_adopt_version(self.raw()) };
    }
}

impl Resolving for FlowBatch {
    fn resolver_reset_rule(&self) -> ResetRule {
        unsafe { crustacean_commit_batch_resolver_reset_rule(self.raw()) }
    }

    fn last_resolver_reset(&self) -> f64 {
        unsafe { crustacean_commit_batch_last_resolver_reset(self.raw()) }
    }

    fn reset_resolvers(&self) {
        unsafe { crustacean_commit_batch_reset_resolvers(self.raw()) };
    }

    fn ask_resolvers(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_ask_resolvers(self.raw()) }.finished()
    }

    fn headers(&self) -> Headers {
        flagged(
            unsafe { crustacean_commit_batch_has_authenticated_headers(self.raw()) },
            Headers::Authenticated,
            Headers::Plain,
        )
    }

    fn ask_ciphers(&self, domains: &[Domain]) {
        unsafe { crustacean_commit_batch_ask_ciphers(self.raw(), Items::from(domains)) };
    }

    fn release_versions_later(&self) {
        unsafe { crustacean_commit_batch_release_versions_later(self.raw()) };
    }

    fn rulings(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_rulings(self.raw()) })
    }

    fn ciphers(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_ciphers(self.raw()) })
    }
}

impl Effects for FlowBatch {
    fn resolvers(&self) -> usize {
        unsafe { crustacean_commit_batch_resolvers(self.raw()) }
    }

    fn versions(&self, resolver: usize) -> usize {
        unsafe { crustacean_commit_batch_versions(self.raw(), resolver) }
    }

    fn transactions_at(&self, resolver: usize, version: usize) -> usize {
        unsafe { crustacean_commit_batch_transactions_at(self.raw(), resolver, version) }
    }

    fn foreign_ruling(&self, resolver: usize, place: Place) -> Ruling {
        flagged(
            unsafe { crustacean_commit_batch_is_committed_by(self.raw(), resolver, place) },
            Ruling::Committed,
            Ruling::Conflict,
        )
    }

    fn foreign_content(&self, place: Place) -> Content {
        flagged(
            unsafe { crustacean_commit_batch_is_foreign_filled(self.raw(), place) },
            Content::Filled,
            Content::Empty,
        )
    }

    fn tenancy(&self) -> Tenancy {
        flagged(
            unsafe { crustacean_commit_batch_requires_tenants(self.raw()) },
            Tenancy::Required,
            Tenancy::Lenient,
        )
    }

    fn check_foreign_tenants(&self, place: Place) -> Result<Ruling, Fault> {
        unsafe { crustacean_commit_batch_check_foreign_tenants(self.raw(), place) }
            .decide(Ruling::Committed, Ruling::Conflict)
    }

    fn apply_foreign(&self, place: Place) -> Result<Recovery, Fault> {
        unsafe { crustacean_commit_batch_apply_foreign(self.raw(), place) }
            .decide(Recovery::Forced, Recovery::Unforced)
    }

    fn keep_store_commit(&self) {
        unsafe { crustacean_commit_batch_keep_store_commit(self.raw()) };
    }

    fn restart_store(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_restart_store(self.raw()) }.finished()
    }

    fn combine_rulings(&self) -> Result<Lock, Fault> {
        unsafe { crustacean_commit_batch_combine_rulings(self.raw()) }
            .decide(Lock::Locked, Lock::Open)
    }

    fn requirement(&self) -> Requirement {
        flagged(
            unsafe { crustacean_commit_batch_requires_system_keys(self.raw()) },
            Requirement::SystemKeys,
            Requirement::Nothing,
        )
    }

    fn reach(&self, transaction: usize) -> Reach {
        flagged(
            unsafe { crustacean_commit_batch_reaches_system_keys(self.raw(), transaction) },
            Reach::System,
            Reach::Data,
        )
    }

    fn ruling(&self, transaction: usize) -> Ruling {
        Ruling::from_code(unsafe { crustacean_commit_batch_ruling(self.raw(), transaction) })
            .expect("a ruling is known")
    }

    fn overrule(&self, transaction: usize, ruling: Ruling) {
        unsafe { crustacean_commit_batch_overrule(self.raw(), transaction, ruling.code()) };
    }

    fn awareness(&self, transaction: usize) -> Awareness {
        flagged(
            unsafe { crustacean_commit_batch_is_lock_aware(self.raw(), transaction) },
            Awareness::Aware,
            Awareness::Unaware,
        )
    }

    fn standing(&self, tenant: Domain) -> Standing {
        match unsafe { crustacean_commit_batch_standing(self.raw(), tenant) } {
            0 => Standing::Unknown,
            1 => Standing::Restricted,
            _ => Standing::Admitted,
        }
    }

    fn report_unknown(&self, tenant: Domain) {
        unsafe { crustacean_commit_batch_report_unknown(self.raw(), tenant) };
    }

    fn note_writer(&self, tenant: Domain) {
        unsafe { crustacean_commit_batch_note_writer(self.raw(), tenant) };
    }

    fn split_raw_access(&self, transaction: usize) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_split_raw_access(self.raw(), transaction) }.finished()
    }

    fn refuse_access(&self, transaction: usize, fault: &Fault) {
        unsafe {
            crustacean_commit_batch_refuse_access(self.raw(), transaction, Outcome::from(*fault))
        };
    }

    fn apply_own(&self, transaction: usize) -> Result<Recovery, Fault> {
        unsafe { crustacean_commit_batch_apply_own(self.raw(), transaction) }
            .decide(Recovery::Forced, Recovery::Unforced)
    }

    fn report_restart(&self, stage: RestartStage) {
        unsafe { crustacean_commit_batch_report_restart(self.raw(), stage) };
    }

    fn adopt_private_mutations(&self) {
        unsafe { crustacean_commit_batch_adopt_private_mutations(self.raw()) };
    }

    fn finish_effects(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_finish_effects(self.raw()) }.finished()
    }

    fn coordinators(&self) -> Coordinators {
        flagged(
            unsafe { crustacean_commit_batch_changes_coordinators(self.raw()) },
            Coordinators::Changed,
            Coordinators::Kept,
        )
    }

    fn change_coordinators(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_change_coordinators(self.raw()) })
    }

    fn missing_domains(&self) -> Vec<Domain> {
        collected::<Domain, Domain>(|visitor| unsafe {
            crustacean_commit_batch_missing_domains(self.raw(), visitor);
        })
    }

    fn ask_missing_ciphers(&self, domains: &[Domain]) -> Operation<()> {
        finished(unsafe {
            crustacean_commit_batch_ask_missing_ciphers(self.raw(), Items::from(domains))
        })
    }
}

impl Writing for FlowBatch {
    fn longest_breath(&self) -> i64 {
        unsafe { crustacean_commit_batch_longest_breath(self.raw()) }
    }

    fn mutations(&self, transaction: usize) -> usize {
        unsafe { crustacean_commit_batch_mutations(self.raw(), transaction) }
    }

    fn open_transaction(&self, transaction: usize) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_open_transaction(self.raw(), transaction) }.finished()
    }

    fn pick(&self, transaction: usize, position: usize) -> Result<Picked, Fault> {
        let picked = unsafe { crustacean_commit_batch_pick(self.raw(), transaction, position) };
        unsafe { crustacean_commit_batch_check_picked(self.raw()) }
            .finished()
            .map(|()| picked.into())
    }

    fn address(&self) {
        unsafe { crustacean_commit_batch_address(self.raw()) };
    }

    fn charge(&self, transaction: usize, position: usize) {
        unsafe { crustacean_commit_batch_charge(self.raw(), transaction, position) };
    }

    fn close_transaction(&self, transaction: usize) {
        unsafe { crustacean_commit_batch_close_transaction(self.raw(), transaction) };
    }

    fn write_open(&self) {
        unsafe { crustacean_commit_batch_write_open(self.raw()) };
    }

    fn check_sealed(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_check_sealed(self.raw()) })
    }

    fn write_sealed(&self) {
        unsafe { crustacean_commit_batch_write_sealed(self.raw()) };
    }

    fn domain(&self) -> Domain {
        unsafe { crustacean_commit_batch_domain(self.raw()) }
    }

    fn seal(&self, domain: Domain) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_seal(self.raw(), domain) }.finished()
    }

    fn backup(&self) -> Backup {
        flagged(
            unsafe { crustacean_commit_batch_is_backed_up(self.raw()) },
            Backup::Running,
            Backup::Idle,
        )
    }

    fn interest(&self) -> Interest {
        flagged(
            unsafe { crustacean_commit_batch_interests_backup(self.raw()) },
            Interest::Recorded,
            Interest::Ignored,
        )
    }

    fn back_up_whole(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_back_up_whole(self.raw()) }.finished()
    }

    fn back_up_clips(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_back_up_clips(self.raw()) }.finished()
    }

    fn backup_logs(&self) -> usize {
        unsafe { crustacean_commit_batch_backup_logs(self.raw()) }
    }

    fn begin_backup_logs(&self) {
        unsafe { crustacean_commit_batch_begin_backup_logs(self.raw()) };
    }

    fn open_backup_log(&self) {
        unsafe { crustacean_commit_batch_open_backup_log(self.raw()) };
    }

    fn backup_tail(&self) -> Tail {
        flagged(
            unsafe { crustacean_commit_batch_has_backup_block(self.raw()) },
            Tail::More,
            Tail::Finished,
        )
    }

    fn copy_backup_block(&self) -> i64 {
        unsafe { crustacean_commit_batch_copy_backup_block(self.raw()) }
    }

    fn close_backup_log(&self) {
        unsafe { crustacean_commit_batch_close_backup_log(self.raw()) };
    }

    fn add_idempotency_ids(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_add_idempotency_ids(self.raw()) }.finished()
    }

    fn expired_ids(&self) -> usize {
        unsafe { crustacean_commit_batch_expired_ids(self.raw()) }
    }

    fn pick_expired(&self, position: usize) -> Picked {
        unsafe { crustacean_commit_batch_pick_expired(self.raw(), position) }.into()
    }

    fn forget_expired(&self) {
        unsafe { crustacean_commit_batch_forget_expired(self.raw()) };
    }

    fn finish_writing(&self, written: Written) {
        unsafe { crustacean_commit_batch_finish_writing(self.raw(), written) };
    }
}

impl Processing for FlowBatch {
    fn begin_processing(&self) {
        unsafe { crustacean_commit_batch_begin_processing(self.raw()) };
    }

    fn start_counting(&self) {
        unsafe { crustacean_commit_batch_start_counting(self.raw()) };
    }

    fn opening(&self) -> Result<Opening, Fault> {
        unsafe { crustacean_commit_batch_opening(self.raw()) }
            .decide(Opening::Awaited, Opening::Passed)
    }

    fn room(&self) -> Room {
        flagged(
            unsafe { crustacean_commit_batch_is_crowded(self.raw()) },
            Room::Crowded,
            Room::Available,
        )
    }

    fn begin_waiting(&self) {
        unsafe { crustacean_commit_batch_begin_waiting(self.raw()) };
    }

    fn finish_waiting(&self) {
        unsafe { crustacean_commit_batch_finish_waiting(self.raw()) };
    }

    fn committed_enough(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_committed_enough(self.raw()) })
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_proxies_changed(self.raw()) })
    }

    fn ask_committed_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_ask_committed_version(self.raw()) })
    }

    fn adopt_committed_version(&self) {
        unsafe { crustacean_commit_batch_adopt_committed_version(self.raw()) };
    }

    fn spin_delay(&self) -> f64 {
        unsafe { crustacean_commit_batch_spin_delay(self.raw()) }
    }

    fn take_state_messages(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_take_state_messages(self.raw()) }.finished()
    }

    fn push(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_push(self.raw()) }.finished()
    }

    fn release_logging(&self) {
        unsafe { crustacean_commit_batch_release_logging(self.raw()) };
    }

    fn pace(&self, spent: f64) -> Pace {
        unsafe { crustacean_commit_batch_pace(self.raw(), spent) }
    }

    fn learn(&self, pace: Pace) -> f64 {
        unsafe { crustacean_commit_batch_learn(self.raw(), pace) }
    }

    fn report_slow(&self, pace: Pace, learned: f64) {
        unsafe { crustacean_commit_batch_report_slow(self.raw(), pace, learned) };
    }
}

impl Logging for FlowBatch {
    fn logged(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_logged(self.raw()) })
    }

    fn overtaken(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_overtaken(self.raw()) })
    }

    fn adopt_known_committed(&self) {
        unsafe { crustacean_commit_batch_adopt_known_committed(self.raw()) };
    }

    fn note_latency(&self) {
        unsafe { crustacean_commit_batch_note_latency(self.raw()) };
    }

    fn pop_state_messages(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_pop_state_messages(self.raw()) }.finished()
    }
}

impl Answering for FlowBatch {
    fn confirm_version(&self) {
        unsafe { crustacean_commit_batch_confirm_version(self.raw()) };
    }

    fn acknowledge_store(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_acknowledge_store(self.raw()) }.finished()
    }

    fn announcement(&self) -> Announcement {
        flagged(
            unsafe { crustacean_commit_batch_needs_announcement(self.raw()) },
            Announcement::Needed,
            Announcement::Superseded,
        )
    }

    fn announce(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_announce(self.raw()) })
    }

    fn advance_committed(&self) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_advance_committed(self.raw()) }.finished()
    }

    fn begin_answers(&self) {
        unsafe { crustacean_commit_batch_begin_answers(self.raw()) };
    }

    fn identity(&self, transaction: usize) -> Identity {
        flagged(
            unsafe { crustacean_commit_batch_is_repeatable(self.raw(), transaction) },
            Identity::Repeatable,
            Identity::Anonymous,
        )
    }

    fn curiosity(&self, transaction: usize) -> Curiosity {
        flagged(
            unsafe { crustacean_commit_batch_wants_conflicts(self.raw(), transaction) },
            Curiosity::WantsConflicts,
            Curiosity::Satisfied,
        )
    }

    fn answer_committed(&self, transaction: usize) {
        unsafe { crustacean_commit_batch_answer_committed(self.raw(), transaction) };
    }

    fn answer_conflicts(&self, transaction: usize) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_answer_conflicts(self.raw(), transaction) }.finished()
    }

    fn refuse_commit(&self, transaction: usize, refusal: Refusal) {
        unsafe { crustacean_commit_batch_refuse_commit(self.raw(), transaction, refusal) };
    }

    fn check_answered(&self, transaction: usize) -> Result<(), Fault> {
        unsafe { crustacean_commit_batch_check_answered(self.raw(), transaction) }.finished()
    }

    fn record_latency(&self, transaction: usize, ended: f64) {
        unsafe { crustacean_commit_batch_record_latency(self.raw(), transaction, ended) };
    }

    fn expect_ids(&self, page: u8, count: i16) {
        unsafe { crustacean_commit_batch_expect_ids(self.raw(), page, count) };
    }

    fn count_answers(&self, committed: usize) {
        unsafe { crustacean_commit_batch_count_answers(self.raw(), committed) };
    }

    fn since_coalesced(&self) -> f64 {
        unsafe { crustacean_commit_batch_since_coalesced(self.raw()) }
    }

    fn coalesce_interval(&self) -> f64 {
        unsafe { crustacean_commit_batch_coalesce_interval(self.raw()) }
    }

    fn regions(&self) -> usize {
        unsafe { crustacean_commit_batch_regions(self.raw()) }
    }

    fn coalesce(&self) {
        unsafe { crustacean_commit_batch_coalesce(self.raw()) };
    }

    fn report_regions(&self) {
        unsafe { crustacean_commit_batch_report_regions(self.raw()) };
    }

    fn adapt_interval(&self) {
        unsafe { crustacean_commit_batch_adapt_interval(self.raw()) };
    }

    fn released(&self) -> Operation<()> {
        finished(unsafe { crustacean_commit_batch_released(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_batch_commit(
    batch: NonNull<RawBatch>,
    proxy: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *proxy },
    };
    completion.run::<()>(commit(FlowBatch { batch, host }))
}
