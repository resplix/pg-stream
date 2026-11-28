//! Package wal — protocol version constants and negotiation helpers.
//!
//! PostgreSQL logical replication protocol version history
//! ========================================================
//!
//! proto_version 1 — PostgreSQL 13+
//!   Base message set. All large in-progress transactions are buffered to disk
//!   before being sent.  Supported output plugin options:
//!     proto_version '1'
//!     publication_names '<name>'
//!
//! proto_version 2 — PostgreSQL 14+
//!   Streaming of large in-progress transactions.  The server streams partial
//!   transaction data before commit, reducing memory usage.  New messages:
//!     StreamStart (S), StreamStop (E), StreamCommit (c), StreamAbort (A).
//!   Additional options: messages 'true', streaming 'true'.
//!
//! proto_version 3 — PostgreSQL 15+
//!   Two-phase commit (2PC) support.  Prepared transactions can be decoded.
//!   New messages: PreparedTransaction, CommitPrepared, RollbackPrepared.
//!   Row-level filtering in publications (WHERE clause) is also added in PG 15.
//!
//! proto_version 4 — PostgreSQL 16+
//!   COPY command support in logical replication (faster initial table sync).
//!   Bidirectional replication.  StreamAbort carries sub-transaction count.
//!   Additional options: binary 'true' (binary value encoding).
//!
//! Compatibility note
//! ------------------
//! A subscriber always requests a proto_version ≤ the server's maximum.
//! Requesting a higher version than the server supports is an error.
//! pg-stream negotiates by querying server_version_num and capping the request.

/// ProtoVersion constants for the pgoutput logical replication plugin.
pub const PROTO_V1: u32 = 1; // PostgreSQL 13+ — base message set
pub const PROTO_V2: u32 = 2; // PostgreSQL 14+ — large transaction streaming
pub const PROTO_V3: u32 = 3; // PostgreSQL 15+ — two-phase commit
pub const PROTO_V4: u32 = 4; // PostgreSQL 16+ — COPY, binary encoding

/// Maps each proto_version to the minimum PostgreSQL `server_version_num`
/// required to use it.
pub const MIN_PG_VERSION_FOR_PROTO: &[(u32, i32)] = &[
    (PROTO_V1, 130_000),
    (PROTO_V2, 140_000),
    (PROTO_V3, 150_000),
    (PROTO_V4, 160_000),
];

#[allow(dead_code)]
fn min_pg_version_for(proto: u32) -> Option<i32> {
    MIN_PG_VERSION_FOR_PROTO
        .iter()
        .find(|(p, _)| *p == proto)
        .map(|(_, v)| *v)
}

/// Returns the highest proto_version supported by a server at the given
/// `server_version_num` (e.g. 160_001 for PostgreSQL 16.1).
///
/// Returns 0 if the server is too old to support logical replication
/// (below PostgreSQL 10, which introduced pgoutput).
pub fn max_supported_proto(server_version_num: i32) -> u32 {
    // Check from highest to lowest so the first match wins.
    let mut best = 0;
    for &(proto, min) in MIN_PG_VERSION_FOR_PROTO {
        if server_version_num >= min && proto > best {
            best = proto;
        }
    }
    best
}

/// Returns the proto_version to request given the server version and the
/// maximum version the client wants to use:
///
/// `min(max_client_version, max_supported_proto(server_version_num))`
///
/// Returns 0 if the server does not support any proto_version.
pub fn negotiate(server_version_num: i32, max_client_version: u32) -> u32 {
    let server_max = max_supported_proto(server_version_num);
    if server_max == 0 {
        return 0;
    }
    if max_client_version > 0 && max_client_version < server_max {
        return max_client_version;
    }
    server_max
}

// PostgreSQLVersionMatrix documents WAL/replication feature availability
// by major version.  This is the reference table for engineering decisions
// about which features pg-stream can use at runtime.
//
//   PG Version | WAL level=logical | pgoutput | proto_v1 | proto_v2 | proto_v3 | proto_v4
//   -----------+-------------------+----------+----------+----------+----------+---------
//   9.4        | YES (first ver)   | NO       | NO       | NO       | NO       | NO
//   10         | YES               | YES      | NO       | NO       | NO       | NO
//   11         | YES               | YES      | NO       | NO       | NO       | NO
//   12         | YES               | YES      | NO       | NO       | NO       | NO
//   13         | YES               | YES      | YES      | NO       | NO       | NO
//   14         | YES               | YES      | YES      | YES      | NO       | NO
//   15         | YES               | YES      | YES      | YES      | YES      | NO
//   16         | YES               | YES      | YES      | YES      | YES      | YES
//   17         | YES               | YES      | YES      | YES      | YES      | YES
//
// Backup/restore compatibility:
//   - Physical (pg_basebackup): SAME major version ONLY.  Cannot restore a
//     PG 15 base backup on a PG 16 server.  Use pg_upgrade for cross-version.
//   - Logical (pg_dump / pg_restore): Forward-compatible within one generation.
//     A PG 15 dump restores on PG 16; a PG 14 dump restores on PG 17.
//     Caveats: system-catalog schema changes may affect dumps of pg_catalog.
//   - pg-stream CTID sharding: The ctid format (uint32 block, uint16 offset)
//     has been stable since at least PG 9.0 and is not expected to change.
//     However, the heap page layout version bumped between PG 8 and PG 9.
//   - Logical replication cross-version: Publisher version MUST be ≤ subscriber
//     version for safe replication.  Replicating from PG 16 to PG 14 is
//     unsupported and may silently drop messages or panic.

/// Human-readable information about a PostgreSQL major version.
#[derive(Debug, Clone, Copy)]
pub struct VersionInfo {
    pub major: u32,
    pub min_version_num: i32, // e.g. 160_000
    pub max_proto_version: u32,
    pub notes: &'static str,
}

/// The authoritative version table for pg-stream feature gating.
pub const KNOWN_VERSIONS: &[VersionInfo] = &[
    VersionInfo {
        major: 9,
        min_version_num: 90_000,
        max_proto_version: 0,
        notes: "Logical replication: wal_level=logical exists but pgoutput not yet available",
    },
    VersionInfo {
        major: 10,
        min_version_num: 100_000,
        max_proto_version: 0,
        notes: "pgoutput introduced; publications and subscriptions; proto negotiation not yet versioned",
    },
    VersionInfo {
        major: 11,
        min_version_num: 110_000,
        max_proto_version: 0,
        notes: "partition support in publications",
    },
    VersionInfo {
        major: 12,
        min_version_num: 120_000,
        max_proto_version: 0,
        notes: "pg_replication_slot_advance(); recovery_min_apply_delay",
    },
    VersionInfo {
        major: 13,
        min_version_num: 130_000,
        max_proto_version: PROTO_V1,
        notes: "proto_version 1: first versioned protocol; large xact streaming (disk-buffered)",
    },
    VersionInfo {
        major: 14,
        min_version_num: 140_000,
        max_proto_version: PROTO_V2,
        notes: "proto_version 2: streaming large xacts before commit; StreamStart/Stop/Commit/Abort",
    },
    VersionInfo {
        major: 15,
        min_version_num: 150_000,
        max_proto_version: PROTO_V3,
        notes: "proto_version 3: two-phase commit decode; row filtering in publications",
    },
    VersionInfo {
        major: 16,
        min_version_num: 160_000,
        max_proto_version: PROTO_V4,
        notes: "proto_version 4: COPY in logical replication; bidirectional replication; binary mode",
    },
    VersionInfo {
        major: 17,
        min_version_num: 170_000,
        max_proto_version: PROTO_V4,
        notes: "Incremental backup (pg_basebackup --incremental); slot synchronisation",
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_proto_pg13_is_v1() {
        assert_eq!(max_supported_proto(130_000), PROTO_V1);
        assert_eq!(max_supported_proto(130_599), PROTO_V1);
    }

    #[test]
    fn max_proto_pg14_is_v2() {
        assert_eq!(max_supported_proto(140_000), PROTO_V2);
    }

    #[test]
    fn max_proto_pg15_is_v3() {
        assert_eq!(max_supported_proto(150_001), PROTO_V3);
    }

    #[test]
    fn max_proto_pg16_and_17_is_v4() {
        assert_eq!(max_supported_proto(160_000), PROTO_V4);
        assert_eq!(max_supported_proto(170_000), PROTO_V4);
    }

    #[test]
    fn max_proto_pre_13_is_zero() {
        assert_eq!(max_supported_proto(120_000), 0);
        assert_eq!(max_supported_proto(90_000), 0);
    }

    #[test]
    fn negotiate_caps_by_client() {
        // Server supports v4, client only wants v2.
        assert_eq!(negotiate(160_000, 2), 2);
    }

    #[test]
    fn negotiate_caps_by_server() {
        // Client wants v4, server only supports v2.
        assert_eq!(negotiate(140_000, 4), 2);
    }

    #[test]
    fn negotiate_zero_when_unsupported() {
        assert_eq!(negotiate(120_000, 4), 0);
    }

    #[test]
    fn negotiate_zero_client_means_use_server_max() {
        // max_client_version == 0 is treated as "no cap".
        assert_eq!(negotiate(150_000, 0), PROTO_V3);
    }

    #[test]
    fn min_pg_version_for_lookup() {
        assert_eq!(min_pg_version_for(PROTO_V4), Some(160_000));
        assert_eq!(min_pg_version_for(99), None);
    }

    #[test]
    fn known_versions_are_monotonic() {
        for w in KNOWN_VERSIONS.windows(2) {
            assert!(
                w[0].min_version_num < w[1].min_version_num,
                "versions must be ascending"
            );
            assert!(w[0].max_proto_version <= w[1].max_proto_version);
        }
    }
}
