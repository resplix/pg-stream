package migrate_test

import (
	"testing"

	"pg-stream/internal/migrate"
)

// ---------------------------------------------------------------------------
// Merkle tree
// ---------------------------------------------------------------------------

func TestBuildMerkleRoot_Empty(t *testing.T) {
	root := migrate.BuildMerkleRoot(nil)
	if root != "" {
		t.Errorf("empty batch: expected empty root, got %q", root)
	}
}

func TestBuildMerkleRoot_SingleRow(t *testing.T) {
	rows := [][]interface{}{{"alice", 30, true}}
	root := migrate.BuildMerkleRoot(rows)
	if len(root) != 64 { // hex-encoded SHA-256 = 64 chars
		t.Errorf("expected 64-char hex root, got %d chars: %q", len(root), root)
	}
}

func TestBuildMerkleRoot_Deterministic(t *testing.T) {
	rows := [][]interface{}{
		{1, "hello"},
		{2, "world"},
		{3, nil},
	}
	r1 := migrate.BuildMerkleRoot(rows)
	r2 := migrate.BuildMerkleRoot(rows)
	if r1 != r2 {
		t.Errorf("BuildMerkleRoot is not deterministic: %q vs %q", r1, r2)
	}
}

func TestBuildMerkleRoot_DifferentRows(t *testing.T) {
	a := migrate.BuildMerkleRoot([][]interface{}{{1, "a"}})
	b := migrate.BuildMerkleRoot([][]interface{}{{1, "b"}})
	if a == b {
		t.Error("different rows should produce different Merkle roots")
	}
}

func TestBuildMerkleRoot_OddRowCount(t *testing.T) {
	// Three rows — the last is duplicated internally.  Should not panic.
	rows := [][]interface{}{{1}, {2}, {3}}
	root := migrate.BuildMerkleRoot(rows)
	if root == "" {
		t.Error("expected non-empty root for 3 rows")
	}
}

// ---------------------------------------------------------------------------
// BatchHasher
// ---------------------------------------------------------------------------

func TestBatchHasher_Empty(t *testing.T) {
	var bh migrate.BatchHasher
	if got := bh.Root(); got != "" {
		t.Errorf("empty BatchHasher root = %q, want \"\"", got)
	}
}

func TestBatchHasher_Accumulates(t *testing.T) {
	var bh migrate.BatchHasher
	bh.Add(migrate.BuildMerkleRoot([][]interface{}{{1}}))
	bh.Add(migrate.BuildMerkleRoot([][]interface{}{{2}}))
	root := bh.Root()
	if len(root) != 64 {
		t.Errorf("BatchHasher root length = %d, want 64", len(root))
	}
}

func TestBatchHasher_IgnoresEmptyBatch(t *testing.T) {
	var bh1, bh2 migrate.BatchHasher
	bh1.Add("abc123")
	bh2.Add("")
	bh2.Add("abc123")
	// Both should produce the same root since empty string is ignored.
	if bh1.Root() != bh2.Root() {
		t.Errorf("empty batch string should be ignored; roots differ: %q vs %q", bh1.Root(), bh2.Root())
	}
}
