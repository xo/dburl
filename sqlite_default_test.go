//go:build !sqlite3wasm

package dburl

import (
	"errors"
	"testing"
)

// TestNoSqlite3Wasm checks that the scheme sqlite3wasm exists only in a build
// with the tag sqlite3wasm (D76).
func TestNoSqlite3Wasm(t *testing.T) {
	if _, err := Parse(`sqlite3wasm::memory:`); !errors.Is(err, ErrUnknownDatabaseScheme) {
		t.Errorf("expected %v, got: %v", ErrUnknownDatabaseScheme, err)
	}
}
