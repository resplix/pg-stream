package scan

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type Partition struct {
	StartBlock uint32
	EndBlock   uint32
}

// PlanPartitions finds the size of the table and splits it into partitions of block size.
func PlanPartitions(ctx context.Context, tx pgx.Tx, tableName string, blocksPerPartition uint32) ([]Partition, error) {
	var relationSize int64
	var blockSize int64

	// Get total relation size and the current block size (usually 8192)
	query := fmt.Sprintf("SELECT pg_relation_size('%s'), current_setting('block_size')::int", tableName)
	err := tx.QueryRow(ctx, query).Scan(&relationSize, &blockSize)
	if err != nil {
		return nil, fmt.Errorf("failed to get relation size: %w", err)
	}

	totalBlocks := uint32(relationSize / blockSize)
	var partitions []Partition

	for i := uint32(0); i < totalBlocks; i += blocksPerPartition {
		end := i + blocksPerPartition - 1
		if end >= totalBlocks {
			end = totalBlocks - 1
		}
		partitions = append(partitions, Partition{
			StartBlock: i,
			EndBlock:   end,
		})
	}

	// If table is empty, return at least one partition for block 0
	if len(partitions) == 0 {
		partitions = append(partitions, Partition{StartBlock: 0, EndBlock: 0})
	}

	return partitions, nil
}
