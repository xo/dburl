//go:build !sqlite3wasm

package dburl

// sqliteDriver is the scheme that a SQLite file resolves to.
const sqliteDriver = "sqlite3"

// sqliteSchemes returns the SQLite schemes. The build tag sqlite3wasm replaces
// them with the one scheme in scheme_sqlite3wasm.go.
func sqliteSchemes() []Scheme {
	return []Scheme{
		{
			Name:        "sqlite3",
			Generator:   GenOpaque,
			Defaults:    map[string]string{"_loc": "auto"},
			Opaque:      true,
			Aliases:     []string{"sqlite"},
			Desc:        "SQLite3",
			Home:        "https://www.sqlite.org",
			GoPackage:   "github.com/mattn/go-sqlite3",
			DriverURL:   "https://github.com/mattn/go-sqlite3",
			RequiresCGO: true,
			Deployment:  DeploymentEmbedded,
			Dialect:     "sqlite3",
		},
		{
			Name:       "moderncsqlite",
			Generator:  GenModernCSqlite,
			Defaults:   map[string]string{"_timezone": "Local"},
			Opaque:     true,
			Aliases:    []string{"mq", "modernsqlite"},
			Desc:       "ModernC SQLite3",
			Home:       "https://www.sqlite.org",
			GoPackage:  "modernc.org/sqlite",
			DriverURL:  "https://gitlab.com/cznic/sqlite",
			Deployment: DeploymentEmbedded,
			Dialect:    "sqlite3",
		},
	}
}
