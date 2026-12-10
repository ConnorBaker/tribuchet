//! Generated gRPC types for the tribuchet protocol.
#![allow(
    clippy::pedantic,
    clippy::large_enum_variant,
    reason = "tonic-generated code"
)]

use std::fmt;

tonic::include_proto!("tribuchet.v1");

/// gRPC message size cap. Metadata messages (BuildRequest, BuildAssignment)
/// carry the whole input closure; tonic's 4 MiB default rejects large
/// but legitimate closures.
pub const MAX_MSG_SIZE: usize = 64 * 1024 * 1024;

/// Exit code the shim returns when the hub declines a build (no capable
/// worker); a patched Nix treats it as "build locally instead".
pub const DECLINE_EXIT_CODE: i32 = 222;

/// The feature of a worker that applies a client's limits
/// (BuildAssignment's `timeout_secs` and `max_silent_secs`). Not a Nix
/// system feature: the hub requires it for a build that carries a limit,
/// and the prefix keeps it apart from those a derivation names itself.
/// Under the same name a hub's response says that it passes limits on.
pub const CLIENT_LIMITS: &str = "tribuchet-client-limits";

/// The feature of a worker each of whose builds writes under a root of
/// its own, which a build whose outputs land elsewhere than its scratch
/// paths requires: several derivations are told one such path. Not a Nix
/// system feature: the hub adds it to the required features of a build
/// that says where its outputs land, as it adds NETWORK.
pub const ROOT: &str = "tribuchet-root";

/// Cap on a single NAR transfer in either direction, enforced by both
/// hub and worker; a `truncate -s 1P $out` build would otherwise tie
/// up the peer and fill its disk.
pub const MAX_NAR_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// The feature of a worker that gives a build with network a network of
/// its own, which every such build requires. Not a Nix system feature:
/// the hub adds it to a fixed-output build's required features, and the
/// prefix keeps it apart from those a derivation names for itself.
pub const NETWORK: &str = "tribuchet-network";

/// Cap on input re-request rounds per build, enforced by both ends;
/// the missing set shrinks each round, so a hub that cannot deliver
/// fails the build instead of looping.
pub const MAX_RESEND_ROUNDS: u32 = 3;

/// Nix's system feature of a dynamic-derivation producer: its builder
/// gets a socket to the client's store (NIX_REMOTE), through which it adds
/// objects and submits its outputs.
pub const BUILDER_RPC: &str = "builder-rpc-v0";

/// Whether a build with `features` (its requiredSystemFeatures) is a
/// producer: attach and the hub both ask this. Never told by NIX_REMOTE,
/// which a recursive-nix build has too.
pub fn producer(features: &[String]) -> bool {
    features.iter().any(|f| f == BUILDER_RPC)
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.epoch, self.seq)
    }
}

impl TmpDirArchive {
    pub fn chunk(build_id: &str, zstd_chunk: Vec<u8>) -> Self {
        Self {
            build_id: build_id.into(),
            zstd_chunk,
            eof: false,
        }
    }

    pub fn eof(build_id: &str) -> Self {
        Self {
            build_id: build_id.into(),
            zstd_chunk: Vec::new(),
            eof: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    /// timeout_secs = 600 as field 15 (tag 15 << 3 | varint = 0x78;
    /// 600 = 0xd8 0x04) and max_silent_secs = 60 as field 16
    /// (tag 16 << 3 = 128 = 0x80 0x01; 60 = 0x3c); 14 is left for the
    /// worker's name.
    #[test]
    fn build_assignment_limits_use_fields_15_and_16() {
        const WIRE: [u8; 6] = [0x78, 0xd8, 0x04, 0x80, 0x01, 0x3c];
        let a = BuildAssignment::decode(&WIRE[..]).unwrap();
        assert_eq!(a.max_silent_secs, 60);
        assert_eq!(a.timeout_secs, 600);
        assert_eq!(a.encode_to_vec(), WIRE);
    }

    /// A producer by its features only: NIX_REMOTE in its env says nothing.
    #[test]
    fn a_producer_is_told_by_its_features() {
        let f = |fs: &[&str]| producer(&fs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
        assert!(f(&["ca-derivations", BUILDER_RPC]));
        assert!(!f(&["recursive-nix"]));
        assert!(!f(&[]));
    }
}
