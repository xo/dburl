//go:build duckdbwasm

package dburl

import "testing"

// duckdbTest returns the driver name of a test case, as the build registers
// it: the one scheme duckdbwasm replaces the DuckDB driver.
func duckdbTest(s string) string {
	if s == "duckdb" {
		return "duckdbwasm"
	}
	return s
}

// duckdbScheme returns the scheme name of a test case, as the build registers it.
func duckdbScheme(s string) string {
	if s == "duckdb" {
		return "duckdbwasm"
	}
	return s
}

// TestDuckdbWasm checks that every name and alias of duckdb opens the one
// scheme duckdbwasm (D80).
func TestDuckdbWasm(t *testing.T) {
	tests := []struct {
		s, dsn string
	}{
		{`duckdbwasm://`, ``},
		{`duckdbwasm://:memory:`, `:memory:`},
		{`duckdbwasm:x.duckdb?threads=4`, `x.duckdb?threads=4`},
		{`duckdbwasm://?threads=1&default_order=desc`, `?default_order=desc&threads=1`},
		{`duckdb:x.duckdb`, `x.duckdb`},
		{`dk:x.duckdb`, `x.duckdb`},
		{`ddb:x.duckdb`, `x.duckdb`},
		{`duck:x.duckdb`, `x.duckdb`},
		{`file:x.duckdb`, `x.duckdb`},
		{`x.duckdb`, `x.duckdb`},
	}
	for _, test := range tests {
		t.Run(test.s, func(t *testing.T) {
			u, err := Parse(test.s)
			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
			if u.SchemeName != "duckdbwasm" || u.Driver != "duckdbwasm" || u.Dialect != "duckdb" {
				t.Errorf("expected duckdbwasm and dialect duckdb, got: %q, %q, %q", u.SchemeName, u.Driver, u.Dialect)
			}
			if u.DSN != test.dsn {
				t.Errorf("expected DSN %q, got: %q", test.dsn, u.DSN)
			}
		})
	}
	if schemeMap["duckdb"] != schemeMap["duckdbwasm"] {
		t.Error("expected duckdb to be an alias of duckdbwasm")
	}
}
