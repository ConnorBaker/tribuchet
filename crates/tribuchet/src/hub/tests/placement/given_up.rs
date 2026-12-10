//! Which builds with no client a seat wants given up.

use super::*;

/// A session with an idle slot that would take a build were its builds
/// with no client given up, and does not, wants them given up: not when
/// it would not take it even then, nor with no idle slot. Each row: the
/// asker's idle slots and, of its three builds on 8 cores, those the
/// decider may give up; the other session has two idle slots, 4 cores.
#[test]
fn a_session_wants_builds_with_no_client_given_up_only_where_they_cost_it_one() {
    for (slots, clientless, wants) in [(1, 3, true), (1, 1, false), (0, 3, false)] {
        let state = hub();
        let a = sized(&state, slots, Some(8), 3);
        let _b = sized(&state, 2, Some(4), 0);
        let open: HashSet<String> = (0..clientless).map(|n: usize| n.to_string()).collect();
        let (no, at) = (HashMap::new(), Instant::now());
        let mut scan = Scan::new(&state.rooms, &state.used, a.id, None, &open, &no, at);
        let j = job(9, Arc::new(Replay::default()));
        assert!(!scan.keeps(&j, true), "kept by the asker");
        let wanted = a.room.take_wants().contains_key(&j.id);
        assert_eq!(wanted, wants, "{slots} idle, {clientless} with no client");
    }
}

/// A seat wants nothing given up for a build it takes itself, nor where a
/// free seat's cores are unknown and builds per core rank nothing. The
/// asker takes the build in each case; build 2 has no client.
#[test]
fn the_winner_and_an_unweighed_scan_want_nothing_given_up() {
    let open: HashSet<String> = ["2".to_owned()].into();
    let (no, at) = (HashMap::new(), Instant::now());
    let j = job(9, Arc::new(Replay::default()));
    // The asker, 3 builds on 8 cores, one with no client, wins over 2 on 4.
    let state = hub();
    let a = sized(&state, 1, Some(8), 3);
    let b = sized(&state, 1, Some(4), 2);
    assert!(Scan::new(&state.rooms, &state.used, a.id, None, &open, &no, at).keeps(&j, true));
    assert!(a.room.take_wants().is_empty(), "the winner wants");
    assert!(b.room.take_wants().is_empty());
    // A third session without cores: the asker keeps it as an equal. It is
    // weighed by its max_jobs, so the asker, 2 builds on 8 cores, is the
    // emptiest.
    let state = hub();
    let a = sized(&state, 1, Some(8), 2);
    let b = sized(&state, 1, Some(8), 3);
    let _c = idle(&state, 1);
    assert!(Scan::new(&state.rooms, &state.used, a.id, None, &open, &no, at).keeps(&j, true));
    assert!(b.room.take_wants().is_empty(), "wanted unweighed");
}

/// A free seat without cores is weighed by its max_jobs (2 here) where
/// builds may be given up too: with no build it is less full than the
/// asker, 2 builds on 4 cores, which neither keeps the build nor wants
/// anything given up. Build 2 has no client.
#[test]
fn a_seat_without_cores_is_weighed_where_builds_may_be_given_up() {
    let open: HashSet<String> = ["2".to_owned()].into();
    let (no, at) = (HashMap::new(), Instant::now());
    let j = job(9, Arc::new(Replay::default()));
    let state = hub();
    let a = sized(&state, 1, Some(4), 2);
    let _c = idle(&state, 1);
    let mut scan = Scan::new(&state.rooms, &state.used, a.id, None, &open, &no, at);
    assert!(
        !scan.keeps(&j, true),
        "kept as an equal of a seat without cores"
    );
    assert!(a.room.take_wants().is_empty(), "the asker wants");
}
