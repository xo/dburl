//go:build !duckdbwasm

package dburl

// duckdbTest returns the driver name of a test case, as the build registers
// it. The default build is the one the cases are written for.
func duckdbTest(s string) string { return s }

// duckdbScheme returns the scheme name of a test case, as the build registers it.
func duckdbScheme(s string) string { return s }
