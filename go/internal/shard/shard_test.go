package shard_test

import (
	"os"
	"testing"

	"pg-stream/internal/shard"
)

// ---------------------------------------------------------------------------
// Plan
// ---------------------------------------------------------------------------

func TestPlan_EvenDistribution(t *testing.T) {
	shards := shard.Plan("public", "users", 0, 99, 10)
	if len(shards) != 10 {
		t.Fatalf("expected 10 shards, got %d", len(shards))
	}
	if shards[0].StartBlock != 0 {
		t.Errorf("first shard StartBlock = %d, want 0", shards[0].StartBlock)
	}
	if shards[9].EndBlock != 99 {
		t.Errorf("last shard EndBlock = %d, want 99", shards[9].EndBlock)
	}
	// No gaps or overlaps.
	for i := 1; i < len(shards); i++ {
		prev, cur := shards[i-1], shards[i]
		if cur.StartBlock != prev.EndBlock+1 {
			t.Errorf("gap/overlap between shard %d (end=%d) and shard %d (start=%d)",
				i-1, prev.EndBlock, i, cur.StartBlock)
		}
	}
}

func TestPlan_FewerBlocksThanShards(t *testing.T) {
	// 3 blocks, 10 shards → at most 3 shards
	shards := shard.Plan("public", "tiny", 0, 2, 10)
	if len(shards) == 0 {
		t.Fatal("expected at least one shard")
	}
	for _, s := range shards {
		if s.StartBlock > s.EndBlock {
			t.Errorf("shard %d has inverted range [%d,%d]", s.ID, s.StartBlock, s.EndBlock)
		}
	}
}

func TestPlan_SingleShard(t *testing.T) {
	shards := shard.Plan("public", "t", 5, 15, 1)
	if len(shards) != 1 {
		t.Fatalf("expected 1 shard, got %d", len(shards))
	}
	if shards[0].StartBlock != 5 || shards[0].EndBlock != 15 {
		t.Errorf("single shard range = [%d,%d], want [5,15]", shards[0].StartBlock, shards[0].EndBlock)
	}
}

func TestPlan_IDsAreSequential(t *testing.T) {
	shards := shard.Plan("public", "t", 0, 49, 5)
	for i, s := range shards {
		if s.ID != i {
			t.Errorf("shard %d has ID %d", i, s.ID)
		}
	}
}

func TestPlan_CoversFullRange(t *testing.T) {
	n := 7
	shards := shard.Plan("public", "t", 0, 99, n)
	if len(shards) == 0 {
		t.Fatal("no shards returned")
	}
	first := shards[0].StartBlock
	last := shards[len(shards)-1].EndBlock
	if first != 0 {
		t.Errorf("coverage start = %d, want 0", first)
	}
	if last != 99 {
		t.Errorf("coverage end = %d, want 99", last)
	}
}

// ---------------------------------------------------------------------------
// Checkpoint round-trip
// ---------------------------------------------------------------------------

func TestCheckpoint_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := shard.Shard{ID: 3, Schema: "public", Table: "users", StartBlock: 100, EndBlock: 199}
	cp := shard.NewFromShard(s)
	cp.LastBlock = 150
	cp.RowsMigrated = 5000
	cp.MerkleRoot = "deadbeef"
	cp.Status = shard.StatusInProgress

	if err := cp.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}

	loaded, err := shard.Load(dir, "public", "users", 3)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded == nil {
		t.Fatal("Load returned nil for existing checkpoint")
	}
	if loaded.LastBlock != 150 {
		t.Errorf("LastBlock = %d, want 150", loaded.LastBlock)
	}
	if loaded.RowsMigrated != 5000 {
		t.Errorf("RowsMigrated = %d, want 5000", loaded.RowsMigrated)
	}
	if loaded.MerkleRoot != "deadbeef" {
		t.Errorf("MerkleRoot = %q, want %q", loaded.MerkleRoot, "deadbeef")
	}
	if loaded.Status != shard.StatusInProgress {
		t.Errorf("Status = %q, want %q", loaded.Status, shard.StatusInProgress)
	}
}

func TestCheckpoint_MissingFile(t *testing.T) {
	dir := t.TempDir()
	cp, err := shard.Load(dir, "public", "nonexistent", 0)
	if err != nil {
		t.Fatalf("unexpected error for missing checkpoint: %v", err)
	}
	if cp != nil {
		t.Error("expected nil checkpoint for missing file, got non-nil")
	}
}

func TestCheckpoint_AtomicWrite(t *testing.T) {
	dir := t.TempDir()
	s := shard.Shard{ID: 0, Schema: "public", Table: "t", StartBlock: 0, EndBlock: 10}
	cp := shard.NewFromShard(s)

	// Two consecutive saves should leave no .tmp file.
	_ = cp.Save(dir)
	cp.LastBlock = 5
	_ = cp.Save(dir)

	tmp := dir + "/public/t/00000.json.tmp"
	_, err := os.Stat(tmp)
	if !os.IsNotExist(err) {
		t.Errorf("tmp file %q should not exist after atomic rename", tmp)
	}
}

func TestCheckpoint_NewFromShard(t *testing.T) {
	s := shard.Shard{ID: 7, Schema: "app", Table: "orders", StartBlock: 50, EndBlock: 100}
	cp := shard.NewFromShard(s)
	if cp.LastBlock != s.StartBlock {
		t.Errorf("NewFromShard: LastBlock = %d, want StartBlock=%d", cp.LastBlock, s.StartBlock)
	}
	if cp.Status != shard.StatusInProgress {
		t.Errorf("NewFromShard: Status = %q, want %q", cp.Status, shard.StatusInProgress)
	}
}
