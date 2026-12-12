// Package dburl parses and opens SQL database connection strings for Go, in
// the style of [net/url.URL].
//
// It handles the URL formats of PostgreSQL, MySQL, SQLite3, Oracle Database
// and Microsoft SQL Server. It also handles most other SQL databases that
// have a public Go driver.
//
// See the [package documentation README section] for more details.
//
// [package documentation README section]: https://pkg.go.dev/github.com/xo/dburl#section-readme
package dburl

import (
	"database/sql"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

// ResolveSchemeType is a configuration setting to open paths on disk using
// [SchemeType], [Stat], and [OpenFile]. Set this to false in an `init()` func
// to disable this behavior.
var ResolveSchemeType = true

// Open takes a URL string, also known as a DSN, in the form of
// "protocol+transport://user:pass@host/dbname?option1=a&option2=b" and opens a
// standard [sql.DB] connection.
//
// See [Parse] for information on formatting URL strings to work properly with Open.
func Open(urlstr string) (*sql.DB, error) {
	u, err := Parse(urlstr)
	if err != nil {
		return nil, err
	}
	if u.SchemeName == "k8s" {
		return nil, ErrUnresolvedForward
	}
	return sql.Open(u.Driver, u.DSN)
}

// OpenMap takes a map of URL components and opens a standard [sql.DB] connection.
//
// See [BuildURL] for information on the recognized map components.
func OpenMap(components map[string]any) (*sql.DB, error) {
	urlstr, err := BuildURL(components)
	if err != nil {
		return nil, err
	}
	return Open(urlstr)
}

// URL wraps the standard [net/url.URL] type, adding the OriginalScheme,
// Transport, SchemeName, Driver, Dialect and DSN strings.
type URL struct {
	// URL is the base [net/url.URL].
	url.URL

	// OriginalScheme is the original parsed scheme (ie, "sq", "mysql+unix", "sap", etc).
	OriginalScheme string
	// Transport is the specified transport protocol (ie, "tcp", "udp",
	// "unix", ...), if provided.
	Transport string
	// SchemeName is the [Scheme.Name] of the parsed scheme, with no alias, as
	// "tidb" for ti:// and tidb://.
	SchemeName string
	// Driver is the name to pass to [sql.Open], which the Go driver
	// registered. It is always set, and it is the SchemeName unless the
	// scheme opens a driver of another name: tidb opens mysql, postgres and
	// cockroachdb open pgx, pq opens postgres, and influxql opens influxdb.
	Driver string
	// Dialect is the [Scheme.Dialect] of the parsed scheme: the Name of the
	// scheme that is canonical for the database product.
	//
	// Use it, and not Driver, to learn which product a URL connects to.
	// Driver names the Go driver, so postgres:// and pgx:// both open pgx,
	// and pq:// opens postgres. All three have the Dialect postgres.
	Dialect string
	// DSN is the built connection "data source name" that can be used in a
	// call to [sql.Open].
	DSN string
	// hostPortDB will be set by Gen*() funcs after determining the host, port,
	// database.
	//
	// When empty, indicates that these values are not special, and can be
	// retrieved as the host, port, and path[1:] as usual.
	hostPortDB []string
	// files is how the call that parsed the URL finds a file (D81).
	files files
}

// Parse parses a URL string, similar to the standard [net/url.Parse].
//
// Handles parsing the OriginalScheme, Transport, SchemeName, Driver, Dialect
// and DSN fields.
//
// Note: an opaque URL is written "scheme:" and not "scheme://". When the
// database scheme does not support an opaque component, Parse rebuilds the
// URL as "scheme://<opaque>" and parses it again.
//
// The options change how the URL is parsed, as [WithApplicationName] does.
// [WithDir], [WithStat] and [WithOpenFile] change where it looks for a file.
func Parse(urlstr string, opts ...Option) (*URL, error) {
	var o parseOptions
	for _, opt := range opts {
		opt(&o)
	}
	return parse(urlstr, o)
}

// An Option changes how [Parse] parses a URL.
type Option func(*parseOptions)

// parseOptions are the options of a call to [Parse].
type parseOptions struct {
	applicationName string
	files           files
}

// WithApplicationName gives a default application name to a scheme that has
// [Scheme.ApplicationName] set. [Parse] adds it as the query option
// application_name when the URL does not name one, or gives it an empty value.
// A name that the URL gives always wins, as with [Scheme.Defaults] (D77).
func WithApplicationName(name string) Option {
	return func(o *parseOptions) {
		o.applicationName = name
	}
}

// parse parses a URL string with the options.
func parse(urlstr string, o parseOptions) (*URL, error) {
	// parse url
	v, err := url.Parse(urlstr)
	switch {
	case err != nil:
		return nil, err
	case v.Scheme == "":
		if ResolveSchemeType {
			if typ, err := schemeType(urlstr, o.files); err == nil {
				return parse(typ+":"+urlstr, o)
			}
		}
		return nil, ErrInvalidDatabaseScheme
	}
	// create url
	u := &URL{
		URL:            *v,
		OriginalScheme: urlstr[:len(v.Scheme)],
		Transport:      "tcp",
	}
	// check for +transport in scheme
	var checkTransport bool
	if i := strings.IndexRune(u.Scheme, '+'); i != -1 {
		u.Transport = urlstr[i+1 : len(v.Scheme)]
		u.Scheme = u.Scheme[:i]
		checkTransport = true
	}
	// get dsn generator
	scheme, ok := schemeMap[u.Scheme]
	switch {
	case !ok:
		return nil, ErrUnknownDatabaseScheme
	case scheme.Name == "file":
		// determine scheme for file
		s := u.opaqueOrPath()
		switch {
		case u.Transport != "tcp",
			strings.Contains(u.OriginalScheme, "+"):
			return nil, ErrInvalidTransportProtocol
		case s == "":
			return nil, ErrMissingPath
		case ResolveSchemeType:
			// propagate the resolution error, as it reports why the path was
			// not recognized (bad header, bad extension, ...)
			typ, err := schemeType(s, o.files)
			if err != nil {
				return nil, err
			}
			return parse(typ+"://"+u.buildOpaque(), o)
		}
		return nil, ErrUnknownFileExtension
	case !scheme.Opaque && u.Opaque != "":
		// if scheme does not understand opaque URLs, retry parsing after
		// building fully qualified URL
		return parse(u.OriginalScheme+"://"+u.buildOpaque(), o)
	case scheme.Opaque && u.Opaque == "":
		// force Opaque
		u.Opaque, u.Host, u.Path, u.RawPath = u.Host+u.Path, "", "", ""
	case !checkTransport && (u.Host == "." || u.Host == "" && strings.TrimPrefix(u.Path, "/") != ""):
		// force unix proto, unless the scheme named a +transport, which for
		// odbc is the driver name
		u.Transport = "unix"
	}
	// a path in a file is absolute when the call has a directory
	if scheme.Opaque {
		u.Opaque = o.files.absolute(u.Opaque)
	}
	u.files = o.files
	// check transport
	if err := u.checkTransport(scheme, checkTransport); err != nil {
		return nil, err
	}
	// set the scheme, and the driver the generator names
	u.SchemeName, u.Dialect = scheme.Name, scheme.Dialect
	rawQuery := u.RawQuery
	defaults := scheme.Defaults
	if scheme.ApplicationName && o.applicationName != "" {
		defaults = maps.Clone(defaults)
		if defaults == nil {
			defaults = make(map[string]string, 1)
		}
		defaults["application_name"] = o.applicationName
	}
	u.RawQuery = withDefaults(u.RawQuery, defaults)
	u.DSN, u.Driver, err = scheme.Generator(u)
	u.RawQuery = rawQuery
	if err != nil {
		return nil, err
	}
	if u.Driver == "" {
		u.Driver = scheme.Name
	}
	return u, nil
}

// withDefaults returns rawQuery with each default that the query does not name
// appended, in the order of the sorted keys. A key that the query gives an
// empty value counts as not named. The query the caller wrote keeps its
// encoding, and a value the caller gave always wins (D65).
func withDefaults(rawQuery string, defaults map[string]string) string {
	if len(defaults) == 0 {
		return rawQuery
	}
	q, _ := url.ParseQuery(rawQuery)
	keys := make([]string, 0, len(defaults))
	for k := range defaults {
		if q.Get(k) == "" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return rawQuery
	}
	sort.Strings(keys)
	// an empty value that the caller wrote is dropped, so the default replaces it
	var parts []string
	for _, part := range strings.Split(rawQuery, "&") {
		if part == "" {
			continue
		}
		k, v, _ := strings.Cut(part, "=")
		if name, err := url.QueryUnescape(k); err == nil && v == "" && defaults[name] != "" {
			continue
		}
		parts = append(parts, part)
	}
	for _, k := range keys {
		parts = append(parts, url.QueryEscape(k)+"="+url.QueryEscape(defaults[k]))
	}
	return strings.Join(parts, "&")
}

// FromMap creates a [URL] using the mapped components.
//
// Recognized components are:
//
//	protocol, proto, scheme
//	transport
//	username, user
//	password, pass
//	hostname, host
//	port
//	path, file, opaque
//	database, dbname, db
//	instance
//	parameters, params, options, opts, query, q
//
// See [BuildURL] for more information.
func FromMap(components map[string]any) (*URL, error) {
	urlstr, err := BuildURL(components)
	if err != nil {
		return nil, err
	}
	return Parse(urlstr)
}

// String satisfies the [fmt.Stringer] interface.
func (u *URL) String() string {
	p := &url.URL{
		Scheme:   u.OriginalScheme,
		Opaque:   u.Opaque,
		User:     u.User,
		Host:     u.Host,
		Path:     u.Path,
		RawPath:  u.RawPath,
		RawQuery: u.RawQuery,
		Fragment: u.Fragment,
	}
	return p.String()
}

// Short provides a short description of the user, host, and database.
func (u *URL) Short() string {
	if u.Scheme == "" {
		return ""
	}
	s := schemeMap[u.Scheme].Aliases[0]
	if u.Scheme == "odbc" {
		n := u.Transport
		if v, ok := schemeMap[n]; ok {
			n = v.Aliases[0]
		}
		s += "+" + n
	} else if u.Transport != "tcp" && u.Transport != "" {
		s += "+" + u.Transport
	}
	s += ":"
	if u.User != nil {
		if n := u.User.Username(); n != "" {
			s += n + "@"
		}
	}
	if u.Host != "" {
		s += u.Host
	}
	if u.Path != "" && u.Path != "/" {
		s += u.Path
	}
	if u.Opaque != "" {
		s += u.Opaque
	}
	return s
}

// Normalize returns the driver, host, port, database, and user name of a URL,
// joined with sep, populating blank fields with empty. When cut is more than
// 0, it drops the empty fields at the end, and keeps the last field that is
// not empty and at least cut fields. It drops a field only when empty is
// the empty string.
func (u *URL) Normalize(sep, empty string, cut int) string {
	s := []string{u.SchemeName, "", "", "", ""}
	if u.Transport != "tcp" && u.Transport != "unix" && u.Transport != "" {
		s[0] += "+" + u.Transport
	}
	// set host port dbname fields
	if u.hostPortDB == nil {
		if u.Opaque != "" {
			u.hostPortDB = []string{u.Opaque, "", ""}
		} else {
			u.hostPortDB = []string{u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")}
		}
	}
	copy(s[1:], u.hostPortDB)
	// set user
	if u.User != nil {
		s[4] = u.User.Username()
	}
	// replace blank entries ...
	for i := 0; i < len(s); i++ {
		if s[i] == "" {
			s[i] = empty
		}
	}
	if cut > 0 {
		// cut the empty fields at the end, and keep at least cut fields
		i := len(s)
		for i > cut && s[i-1] == "" {
			i--
		}
		s = s[:i]
	}
	return strings.Join(s, sep)
}

// checkTransport checks the transport against the transports that the scheme
// allows. A forward URL with no +type has no transport, as k8s://pod.ns/db.
func (u *URL) checkTransport(scheme *Scheme, explicit bool) error {
	if explicit || u.Transport != "tcp" {
		switch {
		case scheme.Transport == TransportNone:
			return ErrInvalidTransportProtocol
		case scheme.Transport&TransportAny != 0 && u.Transport != "",
			scheme.Transport&TransportTCP != 0 && u.Transport == "tcp",
			scheme.Transport&TransportUDP != 0 && u.Transport == "udp",
			scheme.Transport&TransportUnix != 0 && u.Transport == "unix":
		default:
			return ErrInvalidTransportProtocol
		}
	}
	if scheme.Name == "k8s" && !explicit {
		u.Transport = ""
	}
	return nil
}

// buildOpaque builds a opaque path.
func (u *URL) buildOpaque() string {
	var up string
	if u.User != nil {
		up = u.User.String() + "@"
	}
	var q string
	if u.RawQuery != "" {
		q = "?" + u.RawQuery
	}
	var f string
	if u.Fragment != "" {
		f = "#" + u.Fragment
	}
	return up + u.opaqueOrPath() + q + f
}

// opaqueOrPath returns the opaque or path value.
func (u *URL) opaqueOrPath() string {
	if u.Opaque != "" {
		return u.Opaque
	}
	return u.Path
}

// SchemeType returns the scheme type for a path.
func SchemeType(name string) (string, error) {
	return schemeType(name, files{})
}

// SchemeTypeWith returns the scheme type for a path, as [SchemeType] does, with
// the options that find a file: [WithDir], [WithStat] and [WithOpenFile]. The
// other options have no effect on it (D81).
func SchemeTypeWith(name string, opts ...Option) (string, error) {
	var o parseOptions
	for _, opt := range opts {
		opt(&o)
	}
	return schemeType(name, o.files)
}

// schemeType returns the scheme type for a path, found with f.
func schemeType(name string, f files) (string, error) {
	// try to resolve the path on unix systems
	if runtime.GOOS != "windows" {
		// a path that does not exist and has a database extension names a new
		// file, so the walk up to a directory in resolveType must not claim it
		if _, err := f.Stat(name); err != nil {
			if typ, ok := extType(name); ok {
				return typ, nil
			}
		}
		if typ, ok := resolveType(f, name); ok {
			return typ, nil
		}
	}
	if file, err := f.OpenFile(name); err == nil {
		defer file.Close()
		// file exists, match header
		buf := make([]byte, 64)
		if n, _ := file.Read(buf); n == 0 {
			return sqliteDriver, nil
		}
		for _, typ := range fileTypes {
			if typ.f(buf) {
				return typ.driver, nil
			}
		}
		return "", ErrUnknownFileHeader
	}
	// does not exist, match file extension
	if typ, ok := extType(name); ok {
		return typ, nil
	}
	return "", ErrUnknownFileExtension
}

// extType returns the driver for the file extension of a path.
func extType(name string) (string, bool) {
	ext := filepath.Ext(name)
	for _, typ := range fileTypes {
		if typ.ext.MatchString(ext) {
			return typ.driver, true
		}
	}
	return "", false
}

// Error is an error.
type Error string

// Error satisfies the error interface.
func (err Error) Error() string {
	return string(err)
}

// Error values.
const (
	// ErrInvalidDatabaseScheme is the invalid database scheme error.
	ErrInvalidDatabaseScheme Error = "invalid database scheme"
	// ErrUnknownDatabaseScheme is the unknown database type error.
	ErrUnknownDatabaseScheme Error = "unknown database scheme"
	// ErrUnknownFileHeader is the unknown file header error.
	ErrUnknownFileHeader Error = "unknown file header"
	// ErrUnknownFileExtension is the unknown file extension error.
	ErrUnknownFileExtension Error = "unknown file extension"
	// ErrInvalidTransportProtocol is the invalid transport protocol error.
	ErrInvalidTransportProtocol Error = "invalid transport protocol"
	// ErrRelativePathNotSupported is the relative paths not supported error.
	ErrRelativePathNotSupported Error = "relative path not supported"
	// ErrMissingHost is the missing host error.
	ErrMissingHost Error = "missing host"
	// ErrMissingPath is the missing path error.
	ErrMissingPath Error = "missing path"
	// ErrMissingUser is the missing user error.
	ErrMissingUser Error = "missing user"
	// ErrUnresolvedForward is the error for a forward URL, such as k8s+postgres,
	// that was not resolved to a URL for a local port.
	ErrUnresolvedForward Error = "unresolved forward"
	// ErrMissingDriver is the missing ODBC driver error.
	ErrMissingDriver Error = "missing driver"
	// ErrInvalidQuery is the invalid query error.
	ErrInvalidQuery Error = "invalid query"
)

// Stat is the default stat func.
//
// Used internally to stat files, and used when generating the DSNs for
// postgres://, mysql://, file:// schemes, and opaque [URL]'s.
var Stat = func(name string) (fs.FileInfo, error) {
	return fs.Stat(os.DirFS(filepath.Dir(name)), filepath.Base(name))
}

// OpenFile is the default open file func.
//
// Used internally to read file headers.
var OpenFile = func(name string) (fs.File, error) {
	return os.OpenFile(name, os.O_RDONLY, 0)
}

// BuildURL creates a dsn using the mapped components.
//
// Recognized components are:
//
//	protocol, proto, scheme
//	transport
//	username, user
//	password, pass
//	hostname, host
//	port
//	path, file, opaque
//	database, dbname, db
//	instance
//	parameters, params, options, opts, query, q
//
// See [BuildURL] for more information.
func BuildURL(components map[string]any) (string, error) {
	if components == nil {
		return "", ErrInvalidDatabaseScheme
	}
	var urlstr string
	if proto, ok := getComponent(components, "protocol", "proto", "scheme"); ok {
		if transport, ok := getComponent(components, "transport"); ok {
			proto += "+" + transport
		}
		urlstr = proto + ":"
	}
	if host, ok := getComponent(components, "hostname", "host"); ok {
		hostinfo := url.QueryEscape(host)
		if port, ok := getComponent(components, "port"); ok {
			hostinfo += ":" + port
		}
		if user, ok := getComponent(components, "username", "user"); ok {
			userinfo := url.User(user)
			if pass, ok := getComponent(components, "password", "pass"); ok {
				userinfo = url.UserPassword(user, pass)
			}
			hostinfo = userinfo.String() + "@" + hostinfo
		}
		urlstr += "//" + hostinfo
	}
	if pathstr, ok := getComponent(components, "path", "file", "opaque"); ok {
		if urlstr == "" {
			urlstr += "file:"
		}
		urlstr += pathstr
	} else {
		var v []string
		if instance, ok := getComponent(components, "instance"); ok {
			v = append(v, url.PathEscape(instance))
		}
		if dbname, ok := getComponent(components, "database", "dbname", "db"); ok {
			v = append(v, url.PathEscape(dbname))
		}
		if len(v) != 0 {
			if s := path.Join(v...); s != "" {
				urlstr += "/" + s
			}
		}
	}
	if v, ok := getFirst(components, "parameters", "params", "options", "opts", "query", "q"); ok {
		switch z := v.(type) {
		case string:
			if z != "" {
				urlstr += "?" + z
			}
		case map[string]any:
			q := url.Values{}
			for k, v := range z {
				q.Set(k, fmt.Sprintf("%v", v))
			}
			if s := q.Encode(); s != "" {
				urlstr += "?" + s
			}
		default:
			return "", ErrInvalidQuery
		}
	}
	return urlstr, nil
}

// resolveType tries to resolve a path to a Unix domain socket or directory.
func resolveType(f files, s string) (string, bool) {
	if i := strings.LastIndex(s, "?"); i != -1 {
		if _, err := f.Stat(s[:i]); err == nil {
			s = s[:i]
		}
	}
	dir := s
	for dir != "" && dir != "/" && dir != "." {
		// chop off :4444 port
		i, j := strings.LastIndex(dir, ":"), strings.LastIndex(dir, "/")
		if i != -1 && i > j {
			dir = dir[:i]
		}
		switch fi, err := f.Stat(dir); {
		case err == nil && fi.IsDir():
			return "postgres", true
		case err == nil && fi.Mode()&fs.ModeSocket != 0:
			return "mysql", true
		case err == nil:
			return "", false
		}
		if j != -1 {
			dir = dir[:j]
		} else {
			dir = ""
		}
	}
	return "", false
}

// resolveSocket tries to resolve a path of the form "/path/to/socket/dbname"
// to a Unix domain socket.
//
// Returns "/path/to/socket" and "dbname" when Stat reports the path as a
// socket. Returns the original path and the empty string when it does not.
func resolveSocket(f files, s string) (string, string) {
	dir, dbname := s, ""
	for dir != "" && dir != "/" && dir != "." {
		if mode(f, dir)&fs.ModeSocket != 0 {
			return dir, dbname
		}
		dir, dbname = path.Dir(dir), path.Base(dir)
	}
	return s, ""
}

// resolveDir resolves a directory with a :port list.
func resolveDir(f files, s string) (string, string, string) {
	dir := s
	for dir != "" && dir != "/" && dir != "." {
		port := ""
		i, j := strings.LastIndex(dir, ":"), strings.LastIndex(dir, "/")
		if i != -1 && i > j {
			port, dir = dir[i+1:], dir[:i]
		}
		if mode(f, dir)&fs.ModeDir != 0 {
			dbname := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(s, dir), ":"+port), "/")
			return dir, port, dbname
		}
		if j != -1 {
			dir = dir[:j]
		} else {
			dir = ""
		}
	}
	return s, "", ""
}

// mode returns the mode of the path.
func mode(f files, s string) os.FileMode {
	if fi, err := f.Stat(s); err == nil {
		return fi.Mode()
	}
	return 0
}

// getComponent returns the first defined component in the map.
func getComponent(m map[string]any, v ...string) (string, bool) {
	if z, ok := getFirst(m, v...); ok {
		str := fmt.Sprintf("%v", z)
		return str, str != ""
	}
	return "", false
}

// getFirst returns the first value in the map.
func getFirst(m map[string]any, v ...string) (any, bool) {
	for _, s := range v {
		if z, ok := m[s]; ok {
			return z, ok
		}
	}
	return nil, false
}
