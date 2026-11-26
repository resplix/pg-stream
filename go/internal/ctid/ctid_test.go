package ctid_test

import (
	"testing"

	"pg-stream/internal/ctid"
)

// ---------------------------------------------------------------------------
// Parse
// ---------------------------------------------------------------------------

func TestParse_Valid(t *testing.T) {
	cases := []struct {
		input string
		want  ctid.CTID
	}{
		{"(0,1)", ctid.CTID{Block: 0, Offset: 1}},
		{"(100,50)", ctid.CTID{Block: 100, Offset: 50}},
		{"(4294967295,65535)", ctid.CTID{Block: 4294967295, Offset: 65535}},
		{"( 0 , 1 )", ctid.CTID{Block: 0, Offset: 1}}, // whitespace tolerance
	}
	for _, tc := range cases {
		got, err := ctid.Parse(tc.input)
		if err != nil {
			t.Errorf("Parse(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if got != tc.want {
			t.Errorf("Parse(%q) = %v, want %v", tc.input, got, tc.want)
		}
	}
}

func TestParse_Invalid(t *testing.T) {
	cases := []string{
		"",
		"0,1",         // missing parens
		"(0)",         // missing offset
		"(abc,1)",     // non-numeric block
		"(0,abc)",     // non-numeric offset
		"(0,65536)",   // offset overflows uint16
		"(-1,1)",      // negative block
	}
	for _, s := range cases {
		_, err := ctid.Parse(s)
		if err == nil {
			t.Errorf("Parse(%q): expected error, got nil", s)
		}
	}
}

// ---------------------------------------------------------------------------
// String / round-trip
// ---------------------------------------------------------------------------

func TestString(t *testing.T) {
	c := ctid.CTID{Block: 42, Offset: 7}
	want := "(42,7)"
	if got := c.String(); got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestRoundTrip(t *testing.T) {
	inputs := []string{
		"(0,1)",
		"(999999,100)",
		"(4294967295,65535)",
	}
	for _, s := range inputs {
		c, err := ctid.Parse(s)
		if err != nil {
			t.Fatalf("Parse(%q): %v", s, err)
		}
		if got := c.String(); got != s {
			t.Errorf("round-trip %q → %v → %q (mismatch)", s, c, got)
		}
	}
}

// ---------------------------------------------------------------------------
// Ordering
// ---------------------------------------------------------------------------

func TestLess(t *testing.T) {
	a := ctid.CTID{Block: 0, Offset: 1}
	b := ctid.CTID{Block: 0, Offset: 2}
	c := ctid.CTID{Block: 1, Offset: 1}

	cases := []struct {
		l, r    ctid.CTID
		want    bool
		desc    string
	}{
		{a, b, true, "(0,1) < (0,2)"},
		{a, c, true, "(0,1) < (1,1)"},
		{b, a, false, "(0,2) not < (0,1)"},
		{c, a, false, "(1,1) not < (0,1)"},
		{a, a, false, "(0,1) not < itself"},
	}
	for _, tc := range cases {
		if got := tc.l.Less(tc.r); got != tc.want {
			t.Errorf("Less: %s — got %v, want %v", tc.desc, got, tc.want)
		}
	}
}

func TestLessEq(t *testing.T) {
	a := ctid.CTID{Block: 5, Offset: 10}
	b := ctid.CTID{Block: 5, Offset: 10}
	c := ctid.CTID{Block: 6, Offset: 1}

	if !a.LessEq(b) {
		t.Error("equal CTIDs: LessEq should be true")
	}
	if !a.LessEq(c) {
		t.Error("(5,10).LessEq((6,1)) should be true")
	}
	if c.LessEq(a) {
		t.Error("(6,1).LessEq((5,10)) should be false")
	}
}

// ---------------------------------------------------------------------------
// BlockStart / BlockEnd helpers
// ---------------------------------------------------------------------------

func TestBlockHelpers(t *testing.T) {
	start := ctid.BlockStart(10)
	end := ctid.BlockEnd(10)

	if start.Block != 10 || start.Offset != 1 {
		t.Errorf("BlockStart(10) = %v, want (10,1)", start)
	}
	if end.Block != 10 || end.Offset != 65535 {
		t.Errorf("BlockEnd(10) = %v, want (10,65535)", end)
	}
	if !start.Less(end) {
		t.Error("BlockStart should be less than BlockEnd for same block")
	}
}
