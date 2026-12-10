//! A build's usage and profile as the agent tells them and as the hub
//! is told them.

use super::{Profile, Usage};
use crate::proto::{BuildProfile, BuildUsage};

impl From<BuildProfile> for Profile {
    fn from(p: BuildProfile) -> Self {
        Self {
            running_usec: p.running_usec,
            cpu_usec: p.cpu_usec,
            runnable_milli: p.runnable_milli,
            memory_bytes: p.memory_bytes,
        }
    }
}

impl From<sandbox_proto::agent::ExitNotice> for Usage {
    fn from(n: sandbox_proto::agent::ExitNotice) -> Self {
        Self {
            wall_ms: n.wall_ms,
            cpu_usec: n.cpu_usec,
            peak_memory_bytes: n.peak_memory_bytes,
            oom_killed: n.oom_killed,
            frozen_ms: n.frozen_ms,
            profile: None,
        }
    }
}

impl From<Usage> for BuildUsage {
    fn from(u: Usage) -> Self {
        Self {
            wall_ms: u.wall_ms,
            cpu_usec: u.cpu_usec,
            peak_memory_bytes: u.peak_memory_bytes,
            oom_killed: u.oom_killed,
            frozen_ms: u.frozen_ms,
            profile: u.profile.map(|p| BuildProfile {
                running_usec: p.running_usec,
                cpu_usec: p.cpu_usec,
                runnable_milli: p.runnable_milli,
                memory_bytes: p.memory_bytes,
            }),
        }
    }
}
