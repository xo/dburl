package dburl

import (
	"errors"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
)

// fakeFiles returns the options that find the files of m, whose names have no
// leading slash.
func fakeFiles(m fstest.MapFS, dir string) []Option {
	trim := func(name string) string { return strings.TrimPrefix(name, "/") }
	return []Option{
		WithDir(dir),
		WithStat(func(name string) (fs.FileInfo, error) { return fs.Stat(m, trim(name)) }),
		WithOpenFile(func(name string) (fs.File, error) { return m.Open(trim(name)) }),
	}
}

const (
	testSqliteHeader = "SQLite format 3\x00" + "................................................"
	testDuckdbHeader = "\x06\xd7\x6f\x0a\xc2\xda\xb3\xb9DUCK\x40\x00\x00\x00......"
)

// TestWithFiles checks that the options of one call find the files of the
// caller, and that a relative path in a file becomes absolute (D81).
func TestWithFiles(t *testing.T) {
	m := fstest.MapFS{
		"home/user/examples.db": {Data: []byte(testSqliteHeader)},
		"home/user/mydb":        {Data: []byte(testSqliteHeader)},
		"home/user/duck":        {Data: []byte(testDuckdbHeader)},
		"home/user/sub/x.db":    {Data: []byte(testSqliteHeader)},
		"run/pg":                {Mode: fs.ModeDir},
	}
	tests := []struct {
		s      string
		driver string
		dsn    string
	}{
		// a bare path, a relative path and an absolute path
		{`examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`./examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`sub/../examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`/home/user/examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`/elsewhere/x.db`, sqliteTest(`sqlite3`), `/elsewhere/x.db`},
		// found by the header, as the extension says nothing
		{`mydb`, sqliteTest(`sqlite3`), `/home/user/mydb`},
		{`duck`, duckdbTest(`duckdb`), `/home/user/duck`},
		// a file that does not exist is absolute too
		{`new.db`, sqliteTest(`sqlite3`), `/home/user/new.db`},
		{`new.duckdb`, duckdbTest(`duckdb`), `/home/user/new.duckdb`},
		// the query stays as written, and file: and the scheme work as well
		{`sqlite3:examples.db?mode=ro`, sqliteTest(`sqlite3`), `/home/user/examples.db?mode=ro`},
		{`file:examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`file:./sub/x.db?mode=ro`, sqliteTest(`sqlite3`), `/home/user/sub/x.db?mode=ro`},
		{`sqlite3:examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		{`sq://examples.db`, sqliteTest(`sqlite3`), `/home/user/examples.db`},
		// a name that is not a path in a file stays as written
		{`sqlite3::memory:`, sqliteTest(`sqlite3`), `:memory:`},
		{`sqlite3:file:x.db?mode=memory`, sqliteTest(`sqlite3`), `file:x.db?mode=memory`},
		{`duckdb://`, duckdbTest(`duckdb`), ``},
		// the socket directory of postgres
		{`file:/run/pg`, `pgx`, `postgres://?host=%2Frun%2Fpg`},
	}
	for _, test := range tests {
		t.Run(test.s, func(t *testing.T) {
			u, err := Parse(test.s, fakeFiles(m, "/home/user")...)
			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
			if u.Driver != test.driver {
				t.Errorf("expected driver %q, got: %q", test.driver, u.Driver)
			}
			if u.DSN != test.dsn {
				t.Errorf("expected DSN %q, got: %q", test.dsn, u.DSN)
			}
		})
	}
}

// TestWithFilesDefault checks that a call with no option does not look at the
// files of another call, does not join a directory, and leaves a path as it
// was written (D81).
func TestWithFilesDefault(t *testing.T) {
	m := fstest.MapFS{"home/user/mydb": {Data: []byte(testSqliteHeader)}}
	// with the files of the caller the header is found
	if _, err := Parse(`mydb`, fakeFiles(m, "/home/user")...); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	// without them the process has no such file
	if _, err := Parse(`mydb`); !errors.Is(err, ErrInvalidDatabaseScheme) {
		t.Errorf("expected %v, got: %v", ErrInvalidDatabaseScheme, err)
	}
	// no directory, no change of the path, with or without a lookup
	for _, opts := range [][]Option{nil, fakeFiles(m, "")[1:]} {
		u, err := Parse(`new.db`, opts...)
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
		if u.DSN != `new.db` {
			t.Errorf("expected DSN %q, got: %q", `new.db`, u.DSN)
		}
	}
}

// TestWithDirOnly checks that a directory alone changes the path and leaves
// the lookup to the process.
func TestWithDirOnly(t *testing.T) {
	u, err := Parse(`x.sqlite3`, WithDir(`/data`))
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if u.DSN != `/data/x.sqlite3` {
		t.Errorf("expected DSN %q, got: %q", `/data/x.sqlite3`, u.DSN)
	}
}

// TestSchemeTypeWith checks the companion of SchemeType.
func TestSchemeTypeWith(t *testing.T) {
	m := fstest.MapFS{
		"home/user/mydb": {Data: []byte(testSqliteHeader)},
		"home/user/duck": {Data: []byte(testDuckdbHeader)},
	}
	for name, exp := range map[string]string{"mydb": sqliteTest("sqlite3"), "duck": duckdbTest("duckdb")} {
		typ, err := SchemeTypeWith(name, fakeFiles(m, "/home/user")...)
		if err != nil || typ != exp {
			t.Errorf("%s: expected %q, got: %q, %v", name, exp, typ, err)
		}
	}
	if _, err := SchemeTypeWith("mydb"); err == nil {
		t.Error("expected an error without the files of the caller")
	}
}

// TestWithFilesConcurrent checks that calls with different directories at the
// same time do not see each other (D81).
func TestWithFilesConcurrent(t *testing.T) {
	m := fstest.MapFS{}
	var wg sync.WaitGroup
	for _, dir := range []string{"/a", "/b", "/c", "/d"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				u, err := Parse(`x.db`, fakeFiles(m, dir)...)
				if err != nil || u.DSN != dir+"/x.db" {
					t.Errorf("expected %q, got: %v, %v", dir+"/x.db", u, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
