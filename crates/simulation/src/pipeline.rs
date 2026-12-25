use crustacean_commit_proxy::pipeline::{
    Announcement, BatchNumber, Pace, PaceLimits, Pipeline, Room, Smoothing,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;

pub struct ProxyPipeline {
    pipeline: Pipeline,
    pace: Pace,
    smoothing: Smoothing,
}

#[repr(C)]
pub struct RawPipelineLimits {
    window: i64,
    committed: i64,
    buckets: usize,
    longest_delay: f64,
    longest_operation: f64,
    growth: f64,
    shortest_interval: f64,
    longest_interval: f64,
    latency_fraction: f64,
    weight: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_pipeline_create(
    limits: RawPipelineLimits,
) -> *mut ProxyPipeline {
    let pace = PaceLimits {
        longest_delay: limits.longest_delay,
        longest_operation: limits.longest_operation,
        growth: limits.growth,
    };
    Box::into_raw(Box::new(ProxyPipeline {
        pipeline: Pipeline::new(limits.window, Version(limits.committed)),
        pace: Pace::new(pace, limits.buckets),
        smoothing: Smoothing {
            shortest: limits.shortest_interval,
            longest: limits.longest_interval,
            latency_fraction: limits.latency_fraction,
            weight: limits.weight,
        },
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_destroy(pipeline: *mut ProxyPipeline) {
    drop(unsafe { Box::from_raw(pipeline) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_enter(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }.pipeline.enter(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_refuse(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .refuse(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_assign(
    pipeline: *mut ProxyPipeline,
    batch: i64,
    version: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .assign(BatchNumber(batch), Version(version));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_release_versions(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .release_versions(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_process(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .process(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_is_crowded(
    pipeline: *const ProxyPipeline,
    batch: i64,
) -> i32 {
    let room = unsafe { &*pipeline }.pipeline.room(BatchNumber(batch));
    i32::from(room == Room::Crowded)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_log(pipeline: *mut ProxyPipeline, batch: i64) {
    unsafe { &mut *pipeline }.pipeline.log(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_release_logging(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .release_logging(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_skip_logging(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .skip_logging(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_persist_needs_report(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) -> i32 {
    let announcement = unsafe { &mut *pipeline }
        .pipeline
        .persist(BatchNumber(batch));
    i32::from(announcement == Announcement::Needed)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_observe_commit(
    pipeline: *mut ProxyPipeline,
    version: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .observe_commit(Version(version));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_answer(
    pipeline: *mut ProxyPipeline,
    batch: i64,
) {
    unsafe { &mut *pipeline }
        .pipeline
        .answer(BatchNumber(batch));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_delay(
    pipeline: *const ProxyPipeline,
    bucket: usize,
    operations: i64,
) -> f64 {
    unsafe { &*pipeline }.pace.delay(bucket, operations)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_learn(
    pipeline: *mut ProxyPipeline,
    bucket: usize,
    operations: i64,
    seconds: f64,
) -> f64 {
    let pace = &mut unsafe { &mut *pipeline }.pace;
    pace.learn(bucket, operations, seconds);
    pace.operation(bucket)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pipeline_interval(
    pipeline: *const ProxyPipeline,
    current: f64,
    latency: f64,
) -> f64 {
    unsafe { &*pipeline }.smoothing.interval(current, latency)
}
