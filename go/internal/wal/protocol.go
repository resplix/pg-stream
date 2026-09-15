// Package wal — protocol version constants and negotiation helpers.
//
// PostgreSQL logical replication protocol version history
// ========================================================
//
// proto_version 1 — PostgreSQL 13+
//   Base message set. All large in-progress transactions are buffered to disk
//   before being sent.  Supported output plugin options:
//     proto_version '1'
//     publication_names '<name>'
//
// proto_version 2 — PostgreSQL 14+
//   Streaming of large in-progress transactions.  The server streams partial
//   transaction data before commit, reducing memory usage.  New messages:
//     StreamStart (S), StreamStop (E), StreamCommit (c), StreamAbort (A).
//   Additional options: messages 'true', streaming 'true'.
//
// proto_version 3 — PostgreSQL 15+
//   Two-phase commit (2PC) support.  Prepared transactions can be decoded.
//   New messages: PreparedTransaction, CommitPrepared, RollbackPrepared.
//   Row-level filtering in publications (WHERE clause) is also added in PG 15.
//
// proto_version 4 — PostgreSQL 16+
//   COPY command support in logical replication (faster initial table sync).
//   Bidirectional replication.  StreamAbort carries sub-transaction count.
//   Additional options: binary 'true' (binary value encoding).
//
// Compatibility note
// ------------------
// A subscriber always requests a proto_version ≤ the server's maximum.
// Requesting a higher version than the server supports is an error.
// pg-stream negotiates by querying server_version_num and capping the request.
package wal

// ProtoVersion constants for the pgoutput logical replication plugin.
const (
	ProtoV1 = 1 // PostgreSQL 13+ — base message set
	ProtoV2 = 2 // PostgreSQL 14+ — large transaction streaming
	ProtoV3 = 3 // PostgreSQL 15+ — two-phase commit
	ProtoV4 = 4 // PostgreSQL 16+ — COPY, binary encoding
)

// MinPGVersionForProto maps each proto_version to the minimum PostgreSQL
// server_version_num required to use it.
var MinPGVersionForProto = map[int]int{
	ProtoV1: 130000,
	ProtoV2: 140000,
	ProtoV3: 150000,
	ProtoV4: 160000,
}

// MaxSupportedProto returns the highest proto_version supported by a server
// at the given server_version_num (e.g. 160001 for PostgreSQL 16.1).
//
// Returns 0 if the server is too old to support logical replication
// (below PostgreSQL 10, which introduced pgoutput).
func MaxSupportedProto(serverVersionNum int) int {
	switch {
	case serverVersionNum >= MinPGVersionForProto[ProtoV4]:
		return ProtoV4
	case serverVersionNum >= MinPGVersionForProto[ProtoV3]:
		return ProtoV3
	case serverVersionNum >= MinPGVersionForProto[ProtoV2]:
		return ProtoV2
	case serverVersionNum >= MinPGVersionForProto[ProtoV1]:
		return ProtoV1
	default:
		return 0 // logical replication not supported
	}
}

// Negotiate returns the proto_version to request given the server version and
// the maximum version the client wants to use.  The result is:
//
//	min(maxClientVersion, MaxSupportedProto(serverVersionNum))
//
// Returns 0 if the server does not support any proto_version.
func Negotiate(serverVersionNum, maxClientVersion int) int {
	serverMax := MaxSupportedProto(serverVersionNum)
	if serverMax == 0 {
		return 0
	}
	if maxClientVersion > 0 && maxClientVersion < serverMax {
		return maxClientVersion
	}
	return serverMax
}

// PostgreSQLVersionMatrix documents WAL/replication feature availability
// by major version.  This is the reference table for engineering decisions
// about which features pg-stream can use at runtime.
//
//	PG Version | WAL level=logical | pgoutput | proto_v1 | proto_v2 | proto_v3 | proto_v4
//	-----------+-----------------+----------+----------+----------+----------+---------
//	9.4        | YES (first ver)   | NO       | NO       | NO       | NO       | NO
//	10         | YES               | YES      | NO       | NO       | NO       | NO
//	11         | YES               | YES      | NO       | NO       | NO       | NO
//	12         | YES               | YES      | NO       | NO       | NO       | NO
//	13         | YES               | YES      | YES      | NO       | NO       | NO
//	14         | YES               | YES      | YES      | YES      | NO       | NO
//	15         | YES               | YES      | YES      | YES      | YES      | NO
//	16         | YES               | YES      | YES      | YES      | YES      | YES
//	17         | YES               | YES      | YES      | YES      | YES      | YES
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

// VersionInfo holds human-readable information about a PostgreSQL major version.
type VersionInfo struct {
	Major           int
	MinVersionNum   int // e.g. 160000
	MaxProtoVersion int
	Notes           string
}

// KnownVersions is the authoritative version table for pg-stream feature gating.
var KnownVersions = []VersionInfo{
	{9, 90000, 0, "Logical replication: wAL-level=logical exists but pgoutput not yet available"},
	{10, 100000, 0, "pgoutput introduced; publications and subscriptions; proto negotiation not yet versioned"},
	{11, 110000, 0, "partition support in publications"},
	{12, 120000, 0, "pg_replication_slot_advance(); recovery_min_apply_delay"},
	{13, 130000, ProtoV1, "proto_version 1: first versioned protocol; large xact streaming (disk-buffered)"},
	{14, 140000, ProtoV2, "proto_version 2: streaming large xacts before commit; StreamStart/Stop/Commit/Abort"},
	{15, 150000, ProtoV3, "proto_version 3: two-phase commit decode; row filtering in publications"},
	{16, 160000, ProtoV4, "proto_version 4: COPY in logical replication; bidirectional replication; binary mode"},
	{17, 170000, ProtoV4, "Incremental backup (pg_basebackup --incremental); slot synchronisation"},
}
