//! A client's share of the farm (Dominant Resource Fairness).

use std::sync::Arc;

use super::Rooms;
use crate::hub::metrics::bytes_f64;

/// The least dominant share (Dominant Resource Fairness) among
/// `owners`, a build's clients: of the milli-cores and the bytes the
/// builds the sessions route hold for a client, over the sessions'
/// cores, registered or else their max-jobs, and their memory, the
/// larger part. A session whose worker registered no memory counts
/// none, in the total or in a share. 0 for no client.
pub(in crate::hub) fn share(rooms: &Rooms, owners: &[Option<Arc<str>>]) -> f64 {
    let rooms = rooms.lock().unwrap();
    let mut total: (u64, u64) = (0, 0);
    let mut held: Vec<(u64, u64)> = vec![(0, 0); owners.len()];
    for room in rooms.values() {
        let memory = room.memory;
        total.0 += u64::from(room.cores) * 1000;
        total.1 = total.1.saturating_add(memory.unwrap_or(0));
        for routed in room.router.builds.lock().unwrap().values() {
            for (owner, held) in owners.iter().zip(&mut held) {
                if routed.owners.contains(owner) {
                    held.0 += routed.weight;
                    held.1 = held.1.saturating_add(memory.map_or(0, |_| routed.bytes));
                }
            }
        }
    }
    let f = |n: u64| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let frac = |x: f64, of: f64| if of > 0.0 { x / of } else { 0.0 };
    let dominant = |(milli, bytes): (u64, u64)| {
        let cores = frac(f(milli), f(total.0));
        cores.max(frac(bytes_f64(bytes), bytes_f64(total.1)))
    };
    held.into_iter()
        .map(dominant)
        .reduce(f64::min)
        .unwrap_or(0.0)
}
