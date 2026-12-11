//go:build !duckdbwasm

package dburl

// duckdbDriver is the scheme that a DuckDB file resolves to.
const duckdbDriver = "duckdb"

// duckdbSchemes returns the DuckDB scheme. The build tag duckdbwasm replaces it
// with the scheme in scheme_duckdbwasm.go.
func duckdbSchemes() []Scheme {
	return []Scheme{
		{
			Name:        "duckdb",
			Generator:   GenDuckDB,
			Opaque:      true,
			Aliases:     []string{"dk", "ddb", "duck"},
			Desc:        "DuckDB",
			Home:        "https://duckdb.org",
			GoPackage:   "github.com/duckdb/duckdb-go/v2",
			DriverURL:   "https://github.com/duckdb/duckdb-go",
			RequiresCGO: true,
			Deployment:  DeploymentEmbedded,
			Dialect:     "duckdb",
		},
	}
}
