// language: Go, file: expect_test.go, target: Windows/macOS/Linux, Go 1.26
// Unit tables for the gate expect helpers. These live in package gate (not
// gate_test) because matchExpect/readExpect are unexported; the Evaluate-level
// behaviour is covered from gate_test.go.

package gate

import (
	"strings"
	"testing"
)

// TestMatchExpectOperators is the regression table for the operator-prefix
// bug: with ">" tested before ">=", an expectation like ">=0.99" was split
// into op ">" and operand "=0.99"; the operand no longer parsed as a number,
// so the comparison fell back to string equality and every closed bound
// evaluated to false.
func TestMatchExpectOperators(t *testing.T) {
	cases := []struct {
		name string
		v    string
		want string
		pass bool
	}{
		// strict greater-than
		{"gt passes", "0.995", ">0.99", true},
		{"gt fails", "0.98", ">0.995", false},
		{"gt equal is not greater", "0.99", ">0.99", false},

		// closed lower bound (the regression)
		{"gte passes above", "0.995", ">=0.99", true},
		{"gte passes equal", "0.99", ">=0.99", true},
		{"gte fails below", "0.985", ">=0.99", false},

		// strict less-than
		{"lt passes", "0.5", "<0.9", true},
		{"lt fails", "0.95", "<0.9", false},
		{"lt equal is not less", "0.9", "<0.9", false},

		// closed upper bound (the regression)
		{"lte passes below", "0.5", "<=0.9", true},
		{"lte passes equal", "0.9", "<=0.9", true},
		{"lte fails above", "0.91", "<=0.9", false},

		// bare operand = exact numeric equality
		{"eq passes", "90", "90", true},
		{"eq fails", "89", "90", false},
		{"eq compares numerically", "1.0", "1", true},

		// numeric formats
		{"negative lt", "-2.5", "<0", true},
		{"negative lte equal", "-2.5", "<=-2.5", true},
		{"scientific gte equal", "0.0005", ">=5e-4", true},
		{"space after operator", "0.995", ">= 0.99", true},
		{"surrounding spaces on value", "  0.995  ", ">=0.99", true},

		// non-numeric falls back to string equality for every operator
		{"string eq plain", "ok", "ok", true},
		{"string eq gt operator", "ok", ">ok", true},
		{"string neq gt operator", "ok", ">no", false},
		{"string eq gte operator", "pass", ">=pass", true},
		{"number vs non-numeric operand", "0.5", ">n/a", false},

		// malformed operand: never panics, never matches a numeric value
		{"bare gte", "1", ">=", false},
		{"empty expectation", "1", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := matchExpect(tc.v, tc.want)
			if err != nil {
				t.Fatalf("matchExpect(%q, %q) returned error: %v", tc.v, tc.want, err)
			}
			if got != tc.pass {
				t.Fatalf("matchExpect(%q, %q) = %v, want %v", tc.v, tc.want, got, tc.pass)
			}
		})
	}
}

// TestReadExpect covers the "key: value" line format gate commands print:
// Windows CRLF endings, padding spaces, a later longer key that shares the
// prefix (ssim vs ssim_raw), and the missing-key error.
func TestReadExpect(t *testing.T) {
	out := "progress: 3\r\nssim: 0.9955\r\nssim_raw: 0.10\r\nnote:   all green  \r\n"

	t.Run("picks the exact key", func(t *testing.T) {
		got, err := readExpect(out, "ssim")
		if err != nil {
			t.Fatalf("readExpect: %v", err)
		}
		if got != "0.9955" {
			t.Fatalf("value=%q, want %q", got, "0.9955")
		}
	})

	t.Run("trims padding around the value", func(t *testing.T) {
		got, err := readExpect(out, "note")
		if err != nil {
			t.Fatalf("readExpect: %v", err)
		}
		if got != "all green" {
			t.Fatalf("value=%q, want %q", got, "all green")
		}
	})

	t.Run("first match wins", func(t *testing.T) {
		got, err := readExpect("ssim: 1\nssim: 2\n", "ssim")
		if err != nil {
			t.Fatalf("readExpect: %v", err)
		}
		if got != "1" {
			t.Fatalf("value=%q, want %q", got, "1")
		}
	})

	t.Run("missing key is an error naming the key", func(t *testing.T) {
		_, err := readExpect(out, "psnr")
		if err == nil {
			t.Fatal("missing key must be an error")
		}
		if !strings.Contains(err.Error(), "psnr") {
			t.Fatalf("error must name the key: %v", err)
		}
	})
}
