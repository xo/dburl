package dburl

import (
	"io/fs"
	"path/filepath"
	"strings"
)

// files is how a call to [Parse] finds a file. A zero value uses the package
// variables [Stat] and [OpenFile], and joins no directory to a name (D81).
type files struct {
	// dir is the directory that a relative name is joined to.
	dir string
	// stat and open replace the package variables for the call.
	stat func(string) (fs.FileInfo, error)
	open func(string) (fs.File, error)
}

// Stat stats a name with the stat func of the call, or with [Stat].
func (f files) Stat(name string) (fs.FileInfo, error) {
	stat := f.stat
	if stat == nil {
		stat = Stat
	}
	return stat(f.join(name))
}

// OpenFile opens a name with the open func of the call, or with [OpenFile].
func (f files) OpenFile(name string) (fs.File, error) {
	open := f.open
	if open == nil {
		open = OpenFile
	}
	return open(f.join(name))
}

// join returns the name that a lookup uses: a relative name joined to the
// directory, and any other name as it is.
func (f files) join(name string) string {
	if f.dir == "" || filepath.IsAbs(name) {
		return name
	}
	return filepath.Join(f.dir, name)
}

// absolute returns the opaque value of a database in a file, with a relative
// path joined to the directory, when the call has one. It returns the value as
// it is when there is no directory, when the value is empty or already
// absolute, or when it is not a path in a file: a name that starts with a colon,
// such as :memory:, and a URI that starts with file: (D81).
func (f files) absolute(opaque string) string {
	if f.dir == "" || opaque == "" ||
		strings.HasPrefix(opaque, ":") ||
		strings.HasPrefix(strings.ToLower(opaque), "file:") ||
		filepath.IsAbs(opaque) {
		return opaque
	}
	return filepath.Join(f.dir, opaque)
}

// WithDir sets the directory that [Parse] and [SchemeTypeWith] join to a
// relative path, as the working directory of the caller. It is for a caller
// whose files are not the files of the process, and several of whose
// directories can be in use at once.
//
// A URL for a database in a file, such as sqlite3:x.db, then gets the
// absolute path in its DSN, joined to the directory and cleaned, whether or
// not the file exists. A path that is absolute, a name that starts with a
// colon such as :memory:, and a value that starts with file: stay as written.
// Without WithDir, no path changes (D81).
func WithDir(dir string) Option {
	return func(o *parseOptions) {
		o.files.dir = dir
	}
}

// WithStat sets the func that [Parse] and [SchemeTypeWith] use in place of
// [Stat], for one call. A caller that sets it must set [WithOpenFile] to look
// at the same files (D81).
func WithStat(stat func(name string) (fs.FileInfo, error)) Option {
	return func(o *parseOptions) {
		o.files.stat = stat
	}
}

// WithOpenFile sets the func that [Parse] and [SchemeTypeWith] use in place of
// [OpenFile], for one call. A caller that sets it must set [WithStat] to look
// at the same files (D81).
func WithOpenFile(open func(name string) (fs.File, error)) Option {
	return func(o *parseOptions) {
		o.files.open = open
	}
}
