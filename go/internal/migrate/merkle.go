// Package migrate provides the Merkle tree implementation used to build
// tamper-evident batch proofs during snapshot migration.
//
// Design
//
// Each row is serialised to a canonical byte string, then hashed with SHA-256.
// A balanced binary Merkle tree is built over the row hashes.  The root hash is
// stored in the shard Checkpoint; it lets a verifier replay the target rows and
// confirm the tree root matches — without re-reading the source.
//
// If the number of leaves is odd, the last leaf is duplicated so every internal
// node always has two children.  This is the same convention used by Bitcoin and
// many certificate-transparency implementations.
package migrate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// hashRow returns the SHA-256 hash of a row serialised as a JSON array.
// Column order must be deterministic (e.g. pg_attribute attnum order).
func hashRow(row []interface{}) ([]byte, error) {
	b, err := json.Marshal(row)
	if err != nil {
		return nil, fmt.Errorf("merkle: marshal row: %w", err)
	}
	h := sha256.Sum256(b)
	return h[:], nil
}

// hashPair hashes the concatenation of two 32-byte hashes.
func hashPair(left, right []byte) []byte {
	combined := append(left, right...) //nolint:gocritic
	h := sha256.Sum256(combined)
	return h[:]
}

// BuildMerkleRoot returns the hex-encoded Merkle root of rows.
//
// Returns an empty string for an empty batch (no rows).
func BuildMerkleRoot(rows [][]interface{}) string {
	if len(rows) == 0 {
		return ""
	}

	// Build leaf layer.
	leaves := make([][]byte, 0, len(rows))
	for _, row := range rows {
		h, err := hashRow(row)
		if err != nil {
			// Non-serialisable values are hashed as their fmt representation.
			raw := sha256.Sum256([]byte(fmt.Sprintf("%v", row)))
			h = raw[:]
		}
		leaves = append(leaves, h)
	}

	return hex.EncodeToString(merkleRoot(leaves))
}

// merkleRoot reduces a slice of hashes to a single root using pairwise hashing.
func merkleRoot(hashes [][]byte) []byte {
	for len(hashes) > 1 {
		if len(hashes)%2 == 1 {
			// Duplicate last leaf so the layer has an even count.
			hashes = append(hashes, hashes[len(hashes)-1])
		}
		next := make([][]byte, 0, len(hashes)/2)
		for i := 0; i < len(hashes); i += 2 {
			next = append(next, hashPair(hashes[i], hashes[i+1]))
		}
		hashes = next
	}
	return hashes[0]
}

// BatchHasher accumulates Merkle roots for successive batches and produces
// a combined shard-level root.  This allows the shard root to be computed
// incrementally without holding all rows in memory.
type BatchHasher struct {
	batchRoots [][]byte
}

// Add records the hex root of one batch.  Call this after every copyBatch.
func (bh *BatchHasher) Add(hexRoot string) {
	if hexRoot == "" {
		return
	}
	b, err := hex.DecodeString(hexRoot)
	if err != nil {
		// Treat invalid hex as raw bytes.
		raw := sha256.Sum256([]byte(hexRoot))
		b = raw[:]
	}
	bh.batchRoots = append(bh.batchRoots, b)
}

// Root returns the hex-encoded Merkle root of all batch roots added so far.
// Returns "" if no batches have been added.
func (bh *BatchHasher) Root() string {
	if len(bh.batchRoots) == 0 {
		return ""
	}
	return hex.EncodeToString(merkleRoot(bh.batchRoots))
}
