//go:build !duckdbwasm

package dburl

import (
	"errors"
	"testing"
)

// TestNoDuckdbWasm checks that the scheme duckdbwasm exists only in a build
// with the tag duckdbwasm (D80).
func TestNoDuckdbWasm(t *testing.T) {
	if _, err := Parse(`duckdbwasm://`); !errors.Is(err, ErrUnknownDatabaseScheme) {
		t.Errorf("expected %v, got: %v", ErrUnknownDatabaseScheme, err)
	}
}
