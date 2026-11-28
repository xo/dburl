//go:build sqlite3wasm

package dburl

import (
	"regexp"
	"strings"
	"testing"
)

// sqliteDefaultRE matches a default query option of the sqlite3 and
// moderncsqlite schemes, which sqlite3wasm does not set (D76).
var sqliteDefaultRE = regexp.MustCompile(`(_loc=auto|_timezone=Local)&?`)

// sqliteTest returns the driver name or DSN of a test case, as the build
// registers it: the one scheme sqlite3wasm replaces both SQLite drivers and
// sets no default query option.
func sqliteTest(s string) string {
	switch s {
	case "sqlite3", "sqlite":
		return "sqlite3wasm"
	}
	s = sqliteDefaultRE.ReplaceAllString(s, "")
	s = strings.TrimSuffix(s, "&")
	return strings.TrimSuffix(s, "?")
}

// sqliteScheme returns the scheme name of a test case, as the build registers it.
func sqliteScheme(s string) string {
	switch s {
	case "sqlite3", "moderncsqlite":
		return "sqlite3wasm"
	}
	return s
}

// TestSqlite3Wasm checks that every name and alias of sqlite3 and moderncsqlite
// opens the one scheme sqlite3wasm, and that it sets no query option (D76).
func TestSqlite3Wasm(t *testing.T) {
	tests := []struct {
		s, dsn string
	}{
		{`sqlite3wasm::memory:`, `:memory:`},
		{`sqlite3wasm:/tmp/x.db`, `/tmp/x.db`},
		{`sqlite3wasm:x.db?pragma=foreign_keys(0)`, `x.db?pragma=foreign_keys%280%29`},
		{`sqlite3:x.db`, `x.db`},
		{`sqlite:x.db`, `x.db`},
		{`sq:x.db`, `x.db`},
		{`moderncsqlite:x.db`, `x.db`},
		{`modernsqlite:x.db`, `x.db`},
		{`mq:x.db`, `x.db`},
		{`file:x.db`, `x.db`},
		{`file:x.sqlite3`, `x.sqlite3`},
		{`x.sqlite`, `x.sqlite`},
	}
	for _, test := range tests {
		t.Run(test.s, func(t *testing.T) {
			u, err := Parse(test.s)
			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
			if u.SchemeName != "sqlite3wasm" || u.Driver != "sqlite3wasm" || u.Dialect != "sqlite3" {
				t.Errorf("expected sqlite3wasm and dialect sqlite3, got: %q, %q, %q", u.SchemeName, u.Driver, u.Dialect)
			}
			if u.DSN != test.dsn {
				t.Errorf("expected DSN %q, got: %q", test.dsn, u.DSN)
			}
		})
	}
	for _, name := range []string{"sqlite3", "moderncsqlite"} {
		if schemeMap[name] != schemeMap["sqlite3wasm"] {
			t.Errorf("expected %s to be an alias of sqlite3wasm", name)
		}
	}
}
