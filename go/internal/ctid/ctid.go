// Package ctid provides the PostgreSQL tuple identifier type (ctid / TID).
//
// A CTID encodes the physical location of a row on disk: (block, offset).
//
//   - block  — 0-indexed heap page number (uint32 → max ~32 TB per table at 8 KB/page)
//   - offset — 1-indexed item slot within that page (uint16)
//
// CTIDs are ideal for sharding because they map directly to sequential I/O ranges
// on the heap file.  No index traversal is needed — a WHERE ctid BETWEEN ... clause
// turns into a bounded heap scan.
//
// Limitations to keep in mind:
//   - UPDATE always produces a new tuple with a new CTID (the old one is marked dead).
//   - VACUUM and VACUUM FULL may reassign CTIDs as dead slots are reclaimed or the
//     heap is compacted.  Always hold an MVCC snapshot when sharding; never rely on
//     CTIDs read outside the snapshot.
//   - HOT (Heap-Only Tuple) updates stay on the same page but still get a new offset.
package ctid

import (
	"fmt"
	"strconv"
	"strings"
)

// CTID is a PostgreSQL tuple identifier: (block, offset).
// Both fields are exported so the type is directly comparable with ==.
type CTID struct {
	Block  uint32
	Offset uint16
}

// Zero is the smallest addressable CTID.  PostgreSQL offset slots start at 1.
var Zero = CTID{Block: 0, Offset: 1}

// Parse parses a CTID literal of the form "(block,offset)".
// Both block and offset must be non-negative integers.
//
// Example inputs: "(0,1)", "(100, 50)", "(4294967295,65535)"
func Parse(s string) (CTID, error) {
	s = strings.TrimSpace(s)
	if len(s) < 5 || s[0] != '(' || s[len(s)-1] != ')' {
		return CTID{}, fmt.Errorf("ctid: invalid format %q (want \"(block,offset)\")", s)
	}
	inner := s[1 : len(s)-1]
	parts := strings.SplitN(inner, ",", 2)
	if len(parts) != 2 {
		return CTID{}, fmt.Errorf("ctid: missing comma in %q", s)
	}
	block, err := strconv.ParseUint(strings.TrimSpace(parts[0]), 10, 32)
	if err != nil {
		return CTID{}, fmt.Errorf("ctid: invalid block in %q: %w", s, err)
	}
	offset, err := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 16)
	if err != nil {
		return CTID{}, fmt.Errorf("ctid: invalid offset in %q: %w", s, err)
	}
	return CTID{Block: uint32(block), Offset: uint16(offset)}, nil
}

// String returns the canonical PostgreSQL TID literal, e.g. "(42,7)".
// The output is accepted by PostgreSQL as a ::tid cast.
func (c CTID) String() string {
	return fmt.Sprintf("(%d,%d)", c.Block, c.Offset)
}

// Less reports whether c is physically before other (block-major ordering).
func (c CTID) Less(other CTID) bool {
	if c.Block != other.Block {
		return c.Block < other.Block
	}
	return c.Offset < other.Offset
}

// LessEq reports whether c is at or before other.
func (c CTID) LessEq(other CTID) bool {
	return c == other || c.Less(other)
}

// BlockStart returns the CTID for the first usable slot of a heap page.
// PostgreSQL tuple offsets start at 1; offset 0 is never used.
func BlockStart(block uint32) CTID {
	return CTID{Block: block, Offset: 1}
}

// BlockEnd returns a safe upper-bound CTID for a heap page.
// PostgreSQL limits items per page based on min tuple size (~8 bytes),
// which gives at most ~1000 items per 8 KB page.  65535 is a conservative
// sentinel that is always ≥ any real offset.
func BlockEnd(block uint32) CTID {
	return CTID{Block: block, Offset: 65535}
}

// MaxCTIDForTable returns the theoretical maximum CTID for a PostgreSQL table
// given the block size in bytes.
//
// The physical limit:
//
//	max_block = (4,294,967,295)  — uint32 max
//	max_bytes = 4,294,967,295 × blockSizeBytes ≈ 32 TB  (at 8 KB/page)
//
// In practice PostgreSQL splits heaps into 1 GB segments, but the ctid
// block counter is still a uint32 spanning all segments.
func MaxCTIDForTable(blockSizeBytes uint32) CTID {
	// uint32 max blocks × blockSizeBytes gives the physical ceiling
	return CTID{Block: ^uint32(0), Offset: 65535}
}
