//! Module `ctid` provides the PostgreSQL tuple identifier type (ctid / TID).
//!
//! A CTID encodes the physical location of a row on disk: `(block, offset)`.
//!
//! - `block` — 0-indexed heap page number (`u32` → max ~32 TB per table at 8 KB/page)
//! - `offset` — 1-indexed item slot within that page (`u16`)
//!
//! CTIDs are ideal for sharding because they map directly to sequential I/O ranges
//! on the heap file. No index traversal is needed — a `WHERE ctid BETWEEN ...` clause
//! turns into a bounded heap scan.
//!
//! # Limitations to keep in mind
//! - `UPDATE` always produces a new tuple with a new CTID (the old one is marked dead).
//! - `VACUUM` and `VACUUM FULL` may reassign CTIDs as dead slots are reclaimed or the
//!   heap is compacted. Always hold an MVCC snapshot when sharding; never rely on
//!   CTIDs read outside the snapshot.
//! - HOT (Heap-Only Tuple) updates stay on the same page but still get a new offset.

use std::fmt;
use std::num::ParseIntError;
use std::str::FromStr;

/// `Ctid` is a PostgreSQL tuple identifier: `(block, offset)`.
///
/// Deriving `PartialOrd` and `Ord` automatically provides block-major ordering
/// (comparing `block` first, then `offset`) matching Go's `Less` and `LessEq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ctid {
    pub block: u32,
    pub offset: u16,
}

impl Default for Ctid {
    fn default() -> Self {
        Self::ZERO
    }
}

/// Errors that can occur when parsing a `Ctid` from a string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseCtidError {
    InvalidFormat(String),
    MissingComma(String),
    InvalidBlock(String, ParseIntError),
    InvalidOffset(String, ParseIntError),
}

impl fmt::Display for ParseCtidError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat(s) => {
                write!(f, "ctid: invalid format {:?} (want \"(block,offset)\")", s)
            }
            Self::MissingComma(s) => write!(f, "ctid: missing comma in {:?}", s),
            Self::InvalidBlock(s, err) => write!(f, "ctid: invalid block in {:?}: {}", s, err),
            Self::InvalidOffset(s, err) => write!(f, "ctid: invalid offset in {:?}: {}", s, err),
        }
    }
}

impl std::error::Error for ParseCtidError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidBlock(_, err) | Self::InvalidOffset(_, err) => Some(err),
            _ => None,
        }
    }
}

impl Ctid {
    /// The smallest addressable CTID. PostgreSQL offset slots start at 1.
    pub const ZERO: Self = Self {
        block: 0,
        offset: 1,
    };

    /// Creates a new `Ctid`.
    pub const fn new(block: u32, offset: u16) -> Self {
        Self { block, offset }
    }

    /// Parses a CTID literal of the form `"(block,offset)"`.
    /// Both block and offset must be non-negative integers.
    ///
    /// Example inputs: `"(0,1)"`, `"(100, 50)"`, `"(4294967295,65535)"`
    pub fn parse(s: &str) -> Result<Self, ParseCtidError> {
        s.parse()
    }

    /// Returns the CTID for the first usable slot of a heap page.
    /// PostgreSQL tuple offsets start at 1; offset 0 is never used.
    pub const fn block_start(block: u32) -> Self {
        Self { block, offset: 1 }
    }

    /// Returns a safe upper-bound CTID for a heap page.
    /// PostgreSQL limits items per page based on min tuple size (~8 bytes),
    /// which gives at most ~1000 items per 8 KB page. `65535` (`u16::MAX`) is a
    /// conservative sentinel that is always ≥ any real offset.
    pub const fn block_end(block: u32) -> Self {
        Self {
            block,
            offset: u16::MAX,
        }
    }

    /// Returns the theoretical maximum CTID for a PostgreSQL table
    /// given the block size in bytes.
    ///
    /// # The physical limit
    /// - `max_block = 4,294,967,295` (`u32::MAX`)
    /// - `max_bytes = 4,294,967,295 × block_size_bytes ≈ 32 TB` (at 8 KB/page)
    ///
    /// In practice PostgreSQL splits heaps into 1 GB segments, but the ctid
    /// block counter is still a `u32` spanning all segments.
    pub const fn max_for_table(_block_size_bytes: u32) -> Self {
        Self {
            block: u32::MAX,
            offset: u16::MAX,
        }
    }
}

/// Implements standard `str::parse::<Ctid>()` support.
impl FromStr for Ctid {
    type Err = ParseCtidError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();

        let inner = s
            .strip_prefix('(')
            .and_then(|rest| rest.strip_suffix(')'))
            .ok_or_else(|| ParseCtidError::InvalidFormat(s.to_string()))?;

        // Check len < 3 on `inner` (equivalent to len < 5 on `s` including parens)
        if inner.len() < 3 {
            return Err(ParseCtidError::InvalidFormat(s.to_string()));
        }

        let (block_str, offset_str) = inner
            .split_once(',')
            .ok_or_else(|| ParseCtidError::MissingComma(s.to_string()))?;

        let block = block_str
            .trim()
            .parse::<u32>()
            .map_err(|e| ParseCtidError::InvalidBlock(s.to_string(), e))?;

        let offset = offset_str
            .trim()
            .parse::<u16>()
            .map_err(|e| ParseCtidError::InvalidOffset(s.to_string(), e))?;

        Ok(Self { block, offset })
    }
}

/// Returns the canonical PostgreSQL TID literal, e.g. `"(42,7)"`.
/// The output is accepted by PostgreSQL as a `::tid` cast.
impl fmt::Display for Ctid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({},{})", self.block, self.offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_and_display() {
        let ctid: Ctid = "(100, 50)".parse().unwrap();
        assert_eq!(ctid, Ctid::new(100, 50));
        assert_eq!(ctid.to_string(), "(100,50)");

        let max: Ctid = "(4294967295,65535)".parse().unwrap();
        assert_eq!(max, Ctid::max_for_table(8192));
    }

    #[test]
    fn test_ordering() {
        let a = Ctid::new(1, 10);
        let b = Ctid::new(1, 20);
        let c = Ctid::new(2, 1);

        assert!(a < b);
        assert!(b < c);
        assert!(a <= a);
    }

    #[test]
    fn test_parse_errors() {
        assert!(matches!(
            "100,50".parse::<Ctid>(),
            Err(ParseCtidError::InvalidFormat(_))
        ));
        assert!(matches!(
            "(100)".parse::<Ctid>(),
            Err(ParseCtidError::MissingComma(_))
        ));
        assert!(matches!(
            "(-1,5)".parse::<Ctid>(),
            Err(ParseCtidError::InvalidBlock(_, _))
        ));
        assert!(matches!(
            "(1,70000)".parse::<Ctid>(),
            Err(ParseCtidError::InvalidOffset(_, _))
        ));
    }
}
