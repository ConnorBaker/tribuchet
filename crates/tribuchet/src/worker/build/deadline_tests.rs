use std::io::Write;
use std::time::SystemTime;

use super::*;

/// Silence is the running time since the log last grew, from the first
/// look: time frozen does not add to it, and a log last written before
/// that look (an adopted build's) starts it then. The looks are on a
/// paused clock, moved on by hand.
#[tokio::test(start_paused = true)]
async fn silence_is_running_time_since_the_log_last_grew() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("build.log");
    fs::write(&log, "started\n").unwrap();
    fs::File::options()
        .append(true)
        .open(&log)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1))
        .unwrap();
    let secs = Duration::from_secs;
    let mut s = Silence::default();
    let mut was = 0;
    for (t, frozen, append, silent, what) in [
        (0, 0, "", 0, "a log written before the first look"),
        (5, 0, "", 5, "silent since the first look"),
        (10, 3, "", 7, "frozen time added to it"),
        (11, 3, "\n", 0, "output did not end it"),
        (13, 4, "", 1, "silent since the output"),
    ] {
        tokio::time::advance(secs(t - was)).await;
        was = t;
        let mut f = fs::File::options().append(true).open(&log).unwrap();
        f.write_all(append.as_bytes()).unwrap();
        let now = tokio::time::Instant::now().into_std();
        assert_eq!(s.observe(&log, now, secs(frozen)), secs(silent), "{what}");
    }
}

/// A build that exits at its deadline after an hour frozen still has
/// that hour to pack its outputs; one never frozen has 10 minutes.
#[test]
fn a_frozen_build_keeps_its_frozen_time_to_pack() {
    let secs = Duration::from_secs;
    let pack = |now, frozen| packing_time(Some(1100), now, secs(frozen));
    assert_eq!(pack(1100, 3600), Some(secs(3600)), "frozen an hour");
    assert_eq!(pack(1100, 0), Some(secs(600)), "never frozen");
    assert_eq!(pack(4000, 3600), Some(secs(700)), "frozen, later");
}

/// A build's limit is the lesser of the worker's own and its client's;
/// a 0 leaves the other, as from a client or hub predating the fields.
#[test]
fn a_build_is_limited_by_the_lesser_of_the_workers_and_its_clients() {
    for (own, asked, lesser) in [
        (600, 0, 600),
        (600, 60, 60),
        (60, 600, 60),
        (0, 60, 60),
        (0, 0, 0),
    ] {
        let secs = Duration::from_secs;
        assert_eq!(limit(secs(own), asked), secs(lesser), "{own} {asked}");
    }
}

/// A timeout of 5 s does not end a build before 5 s have passed,
/// whatever fraction of a second its builder started at, and ends it
/// once 6 s have.
#[test]
fn a_timeout_does_not_end_a_build_early() {
    let frozen = Duration::ZERO;
    for start_ms in [1_000_000, 1_000_001, 1_000_500, 1_000_999] {
        let deadline_unix = start_ms / 1000 + 5;
        let past = |ran_ms| past_deadline(deadline_unix, (start_ms + ran_ms) / 1000, frozen);
        assert!(!past(4_999), "ended early, started at {start_ms} ms");
        assert!(past(6_000), "not ended, started at {start_ms} ms");
    }
}

/// A build whose deadline is 1100 and which was frozen for 30 s has run
/// out its timeout once the clock is past 1130; a part of a second more
/// frozen moves that on by a whole one, so the build is not ended early.
#[test]
fn frozen_time_moves_the_deadline_on() {
    assert!(!past_deadline(1100, 1130, Duration::from_secs(30)));
    assert!(past_deadline(1100, 1131, Duration::from_secs(30)));
    assert!(!past_deadline(1100, 1131, Duration::from_millis(30_001)));
}
