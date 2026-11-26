// Package shard defines the Shard type and the Plan() function that splits
// a table's physical block range into independently processable work units.
//
// Each shard maps to a contiguous range [StartBlock, EndBlock] of heap pages.
// Workers process shards in parallel, each holding its own MVCC snapshot transaction.
package shard

import (
	"fmt"

	"pg-stream/internal/ctid"
)

// Shard is a contiguous range of heap blocks for a single table.
//
// Workers process shards independently.  The range is [StartBlock, EndBlock] inclusive.
// A shard with StartBlock == EndBlock covers exactly one heap page.
type Shard struct {
	ID         int
	Schema     string
	Table      string
	StartBlock uint32
	EndBlock   uint32
}

// StartCTID returns the CTID of the first addressable tuple in this shard.
func (s Shard) StartCTID() ctid.CTID { return ctid.BlockStart(s.StartBlock) }

// EndCTID returns the CTID sentinel for the last addressable slot in this shard.
func (s Shard) EndCTID() ctid.CTID { return ctid.BlockEnd(s.EndBlock) }

// String returns a human-readable label useful for log lines.
func (s Shard) String() string {
	return fmt.Sprintf("shard[%d] %s.%s blocks[%d-%d]", s.ID, s.Schema, s.Table, s.StartBlock, s.EndBlock)
}

// Plan splits the block range [minBlock, maxBlock] into at most n shards.
//
// Distribution rules:
//   - Blocks are divided evenly; the last shard absorbs any remainder.
//   - If the range contains fewer blocks than n, each non-empty block
//     becomes its own shard (fewer than n shards may be returned).
//   - n < 1 is treated as n = 1.
//   - minBlock > maxBlock is normalised to a single-block range.
//
// The returned shards are contiguous and non-overlapping:
//
//	shards[i].EndBlock + 1 == shards[i+1].StartBlock
func Plan(schema, table string, minBlock, maxBlock uint32, n int) []Shard {
	if n < 1 {
		n = 1
	}
	if maxBlock < minBlock {
		maxBlock = minBlock
	}

	totalBlocks := maxBlock - minBlock + 1
	blocksPerShard := totalBlocks / uint32(n)
	if blocksPerShard == 0 {
		blocksPerShard = 1
	}

	var shards []Shard
	cur := minBlock
	for i := 0; i < n && cur <= maxBlock; i++ {
		end := cur + blocksPerShard - 1
		// Last shard stretches to cover any remainder.
		if i == n-1 || end >= maxBlock {
			end = maxBlock
		}
		shards = append(shards, Shard{
			ID:         i,
			Schema:     schema,
			Table:      table,
			StartBlock: cur,
			EndBlock:   end,
		})
		cur = end + 1
	}
	return shards
}
