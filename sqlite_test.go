//go:build !sqlite3wasm

package dburl

// sqliteTest returns the driver name or DSN of a test case, as the build
// registers it. The default build is the one the cases are written for.
func sqliteTest(s string) string { return s }

// sqliteScheme returns the scheme name of a test case, as the build registers it.
func sqliteScheme(s string) string { return s }
