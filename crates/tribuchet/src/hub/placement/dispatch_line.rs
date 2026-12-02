//! The log line of a build's dispatch.

use std::time::Instant;

use super::super::naming::drv_name;
use super::super::record::{Dispatched, cores};
use super::super::state::Job;
use super::{Priority, Used};

/// Log `job`'s dispatch to `worker`: the session's admission, what the
/// build is taken to use and from which runs, how many other sessions
/// that serve it have an idle slot, the worker's factor in `used` and
/// the build's seconds there, the worker's size and load with it, the
/// least dominant share among its clients (`share`), and its path and
/// wait (Priority). A load of more memory than the worker has is said so: nothing holds
/// a build back for it.
pub(in crate::hub) fn log_dispatch(
    job: &Job,
    worker: &str,
    d: &Dispatched,
    used: &Used,
    share: f64,
) {
    let (id, e) = (&job.id, &d.expected);
    let p = Priority::of(job, Instant::now());
    let (load_milli, load_mem) = d.load;
    // Sorted and each once, so that one set of features reads one way.
    let mut features: Vec<&str> = job.features.iter().map(String::as_str).collect();
    features.sort_unstable();
    features.dedup();
    // Its worker's factor, 1 if never compared, and its seconds there.
    let speed = used.speed(worker).unwrap_or(1.0);
    let secs_on = used.secs(&job.req).map(|unit| unit / speed);
    let round3 = |x: f64| (x * 1000.0).round() / 1000.0;
    tracing::info!(
        id,
        worker,
        drv = drv_name(&job.req).unwrap_or_default(),
        resumed = d.resumed,
        capacity = d.capacity,
        assignments = d.assignments,
        free = d.free,
        sent = d.sent,
        features = (!features.is_empty()).then(|| features.join(",")),
        idle_elsewhere = d.idle_elsewhere,
        learned = e.level.name(),
        expect_mem = e.bytes,
        expect_cores = cores(e.milli),
        expect_secs = e.secs,
        speed = round3(speed),
        expect_secs_on = secs_on.map(round3),
        oom_runs = e.oom,
        load_mem,
        load_cores = cores(load_milli),
        memory = d.memory,
        cores = d.cores,
        share,
        path = p.path,
        waited = p.wait,
        expect_below = p.path,
        "dispatching build"
    );
    if let Some(memory) = d.memory.filter(|m| load_mem > *m) {
        tracing::info!(id, worker, load_mem, memory, "placed over predicted memory");
    }
}
