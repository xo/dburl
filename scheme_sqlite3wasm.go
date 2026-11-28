//go:build sqlite3wasm

package dburl

// sqliteDriver is the scheme that a SQLite file resolves to.
const sqliteDriver = "sqlite3wasm"

// sqliteSchemes returns the SQLite scheme for a build with the tag sqlite3wasm.
//
// The one scheme, sqlite3wasm, takes the place of sqlite3 and moderncsqlite and
// has every name and alias of both, so a URL for either one opens it. It sets no
// default query option. The driver refuses every key but pragma (D76).
func sqliteSchemes() []Scheme {
	return []Scheme{
		{
			Name:       "sqlite3wasm",
			Generator:  GenOpaque,
			Opaque:     true,
			Aliases:    []string{"sq", "sqlite", "sqlite3", "mq", "modernsqlite", "moderncsqlite"},
			Desc:       "SQLite3 WebAssembly",
			Home:       "https://www.sqlite.org",
			GoPackage:  "github.com/xo/sqlite3wasm",
			DriverURL:  "https://github.com/xo/sqlite3wasm",
			Deployment: DeploymentEmbedded,
			Dialect:    "sqlite3",
		},
	}
}
