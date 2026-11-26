package shard

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Status values for Checkpoint.Status.
const (
	StatusInProgress = "in_progress"
	StatusComplete   = "complete"
)

// Checkpoint records per-shard migration progress on disk.
//
// After every batch of blocks is copied to the target, the checkpoint is written
// atomically (write tmp → rename).  On crash and restart, the worker reads this
// file and resumes from LastBlock — it will never process a block twice, and it
// will never restart from zero.
//
// Checkpoint files live at:
//
//	<dir>/<schema>/<table>/<shardID padded to 5 digits>.json
//
// The MerkleRoot field accumulates the batch-level hashes for the shard, allowing
// post-migration integrity verification without re-reading the source.
type Checkpoint struct {
	ShardID      int       `json:"shard_id"`
	Schema       string    `json:"schema"`
	Table        string    `json:"table"`
	StartBlock   uint32    `json:"start_block"`
	EndBlock     uint32    `json:"end_block"`
	LastBlock    uint32    `json:"last_block"`     // last fully processed block (inclusive)
	RowsMigrated int64     `json:"rows_migrated"`
	Status       string    `json:"status"`         // "in_progress" | "complete"
	MerkleRoot   string    `json:"merkle_root,omitempty"`
	LastUpdated  time.Time `json:"last_updated"`
}

// path returns the absolute path for this checkpoint's JSON file.
func path(dir, schema, table string, shardID int) string {
	return filepath.Join(dir, schema, table, fmt.Sprintf("%05d.json", shardID))
}

// Load reads the checkpoint for the given shard from dir.
//
// Returns (nil, nil) if no checkpoint file exists — this means the shard has
// never been started and should begin from its StartBlock.
// Returns a non-nil error only for real I/O or parse failures.
func Load(dir, schema, table string, shardID int) (*Checkpoint, error) {
	p := path(dir, schema, table, shardID)
	data, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("checkpoint.Load: read %s: %w", p, err)
	}
	var cp Checkpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return nil, fmt.Errorf("checkpoint.Load: corrupt JSON at %s: %w", p, err)
	}
	return &cp, nil
}

// Save writes cp to disk atomically using a write-then-rename strategy.
//
// The file is first written as <path>.tmp, then renamed to <path>.
// On Linux, rename(2) is atomic within the same filesystem, so a crash
// mid-write will leave the previous checkpoint intact.
func (c *Checkpoint) Save(dir string) error {
	p := path(dir, c.Schema, c.Table, c.ShardID)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return fmt.Errorf("checkpoint.Save: mkdir: %w", err)
	}
	c.LastUpdated = time.Now().UTC()
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("checkpoint.Save: marshal: %w", err)
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("checkpoint.Save: write tmp: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		return fmt.Errorf("checkpoint.Save: rename: %w", err)
	}
	return nil
}

// NewFromShard initialises a fresh Checkpoint for the given shard.
// LastBlock is set to StartBlock, meaning nothing has been processed yet.
func NewFromShard(s Shard) *Checkpoint {
	return &Checkpoint{
		ShardID:    s.ID,
		Schema:     s.Schema,
		Table:      s.Table,
		StartBlock: s.StartBlock,
		EndBlock:   s.EndBlock,
		LastBlock:  s.StartBlock,
		Status:     StatusInProgress,
	}
}
