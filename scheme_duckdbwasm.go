//go:build duckdbwasm

package dburl

// duckdbDriver is the scheme that a DuckDB file resolves to.
const duckdbDriver = "duckdbwasm"

// duckdbSchemes returns the DuckDB scheme for a build with the tag duckdbwasm.
//
// The one scheme, duckdbwasm, takes the place of duckdb and has its name and
// every alias, so a URL for duckdb opens it (D80).
func duckdbSchemes() []Scheme {
	return []Scheme{
		{
			Name:       "duckdbwasm",
			Generator:  GenDuckDB,
			Opaque:     true,
			Aliases:    []string{"dk", "ddb", "duck", "duckdb"},
			Desc:       "DuckDB WebAssembly",
			Home:       "https://duckdb.org",
			GoPackage:  "github.com/xo/duckdbwasm",
			DriverURL:  "https://github.com/xo/duckdbwasm",
			Deployment: DeploymentEmbedded,
			Dialect:    "duckdb",
		},
	}
}
