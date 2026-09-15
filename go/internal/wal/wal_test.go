package wal_test

import (
	"testing"

	"pg-stream/internal/wal"
)

// ---------------------------------------------------------------------------
// MaxSupportedProto
// ---------------------------------------------------------------------------

func TestMaxSupportedProto(t *testing.T) {
	cases := []struct {
		serverVersion int
		wantProto     int
	}{
		{90600, 0},   // PG 9.6 — no pgoutput
		{100000, 0},  // PG 10 — pgoutput exists but no versioned proto
		{120004, 0},  // PG 12 — still no proto_version
		{130000, 1},  // PG 13 — proto_version 1
		{130007, 1},  // PG 13.7
		{140000, 2},  // PG 14 — proto_version 2
		{140005, 2},  // PG 14.5
		{150000, 3},  // PG 15
		{160001, 4},  // PG 16.1
		{170000, 4},  // PG 17
	}
	for _, tc := range cases {
		got := wal.MaxSupportedProto(tc.serverVersion)
		if got != tc.wantProto {
			t.Errorf("MaxSupportedProto(%d) = %d, want %d", tc.serverVersion, got, tc.wantProto)
		}
	}
}

// ---------------------------------------------------------------------------
// Negotiate
// ---------------------------------------------------------------------------

func TestNegotiate(t *testing.T) {
	cases := []struct {
		serverVersion    int
		maxClientVersion int
		want             int
		desc             string
	}{
		{160000, 4, 4, "PG16 client wants v4 → gets v4"},
		{160000, 2, 2, "PG16 client caps at v2 → gets v2"},
		{140000, 4, 2, "PG14 server limits to v2 even if client wants v4"},
		{130000, 4, 1, "PG13 server limits to v1"},
		{120000, 4, 0, "PG12 does not support versioned proto"},
		{160000, 0, 4, "client maxVersion=0 means no preference → gets server max"},
	}
	for _, tc := range cases {
		got := wal.Negotiate(tc.serverVersion, tc.maxClientVersion)
		if got != tc.want {
			t.Errorf("Negotiate(%d, %d) = %d, want %d  [%s]",
				tc.serverVersion, tc.maxClientVersion, got, tc.want, tc.desc)
		}
	}
}

// ---------------------------------------------------------------------------
// KnownVersions completeness
// ---------------------------------------------------------------------------

func TestKnownVersions_NotEmpty(t *testing.T) {
	if len(wal.KnownVersions) == 0 {
		t.Fatal("KnownVersions is empty")
	}
}

func TestKnownVersions_MonotonicallyIncreasing(t *testing.T) {
	for i := 1; i < len(wal.KnownVersions); i++ {
		if wal.KnownVersions[i].MinVersionNum <= wal.KnownVersions[i-1].MinVersionNum {
			t.Errorf("KnownVersions not sorted at index %d: %d <= %d",
				i, wal.KnownVersions[i].MinVersionNum, wal.KnownVersions[i-1].MinVersionNum)
		}
	}
}

func TestKnownVersions_Proto4IsForPG16(t *testing.T) {
	for _, v := range wal.KnownVersions {
		if v.Major == 16 && v.MaxProtoVersion != wal.ProtoV4 {
			t.Errorf("PG16 entry should have MaxProtoVersion=%d, got %d", wal.ProtoV4, v.MaxProtoVersion)
		}
	}
}
