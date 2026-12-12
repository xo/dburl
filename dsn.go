package dburl

import (
	"fmt"
	"net"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// OdbcIgnoreQueryPrefixes are the query prefixes to ignore when generating the
// odbc DSN. Used by [GenOdbc].
var OdbcIgnoreQueryPrefixes []string

// GenScheme returns a generator that will generate a scheme based on the
// passed scheme DSN.
func GenScheme(scheme string) func(*URL) (string, string, error) {
	return func(u *URL) (string, string, error) {
		z := &url.URL{
			Scheme:   scheme,
			Opaque:   u.Opaque,
			User:     u.User,
			Host:     u.Host,
			Path:     u.Path,
			RawPath:  u.RawPath,
			RawQuery: u.RawQuery,
			Fragment: u.Fragment,
		}
		if z.Host == "" {
			z.Host = "localhost"
		}
		return z.String(), "", nil
	}
}

// GenSchemeHost returns a generator that rewrites only the scheme, as
// [GenScheme] does, and that returns [ErrMissingHost] when the URL names no
// host. It is for a scheme whose host is not a server, such as the project of
// bigquery, where localhost is never right (D38).
func GenSchemeHost(scheme string) func(*URL) (string, string, error) {
	gen := GenScheme(scheme)
	return func(u *URL) (string, string, error) {
		if u.Host == "" {
			return "", "", ErrMissingHost
		}
		return gen(u)
	}
}

// genSchemeSuffix returns a generator that works as [GenSchemeHost] does, and
// that adds suffix to the host of a hosted service when the URL names a short
// form of it (D62). The suffix is added only to a host that does not end that
// way, in any letter case, that has no port and that is not an IP address. When
// bare is true, only a host with no dot gets it, because a dotted host is
// already a full name of another cloud.
func genSchemeSuffix(scheme, suffix string, bare bool) func(*URL) (string, string, error) {
	gen := GenSchemeHost(scheme)
	return func(u *URL) (string, string, error) {
		return gen(withHostSuffix(u, suffix, bare))
	}
}

// withHostSuffix returns u with suffix added to its host, as [genSchemeSuffix]
// describes, and returns u itself when nothing is added.
func withHostSuffix(u *URL, suffix string, bare bool) *URL {
	host := u.Hostname()
	if host == "" || u.Port() != "" || net.ParseIP(host) != nil ||
		strings.HasSuffix(strings.ToLower(host), suffix) || (bare && strings.Contains(host, ".")) {
		return u
	}
	z := *u
	z.Host = host + suffix
	return &z
}

// genRewrite writes u with the scheme of the driver, which a driver that
// refuses any scheme but its own name needs. The user information, the path
// with its escaping and the passed raw query pass through. The host defaults
// to localhost, and the port to the passed port, which is empty for a driver
// that has a default port of its own (D34).
func genRewrite(u *URL, scheme, port, rawQuery string) string {
	host := "localhost"
	if h := u.Hostname(); h != "" {
		host = h
	}
	if p := u.Port(); p != "" {
		port = p
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		host += ":" + port
	}
	z := &url.URL{
		Scheme:   scheme,
		User:     u.User,
		Host:     host,
		Path:     u.Path,
		RawPath:  u.RawPath,
		RawQuery: rawQuery,
	}
	return z.String()
}

// GenFromURL returns a func that generates a DSN based on parameters of the
// passed URL.
//
// The query is rebuilt with [net/url.Values.Encode], which writes a space as
// a +, and a key that appears more than once is joined into one value with
// spaces. Do not use it for a driver that reads a + as itself, such as pgx,
// which has [GenPgxFromURL], or for a driver that takes a repeated key.
func GenFromURL(urlstr string) func(*URL) (string, string, error) {
	z, err := url.Parse(urlstr)
	if err != nil {
		panic(err)
	}
	return func(u *URL) (string, string, error) {
		opaque := z.Opaque
		if u.Opaque != "" {
			opaque = u.Opaque
		}
		user := z.User
		if u.User != nil {
			user = u.User
		}
		host, port := z.Hostname(), z.Port()
		if h := u.Hostname(); h != "" {
			host = h
		}
		if p := u.Port(); p != "" {
			port = p
		}
		if port != "" {
			host += ":" + port
		}
		pstr := z.Path
		if u.Path != "" {
			pstr = u.Path
		}
		rawPath := z.RawPath
		if u.RawPath != "" {
			rawPath = u.RawPath
		}
		q := z.Query()
		for k, v := range u.Query() {
			q.Set(k, strings.Join(v, " "))
		}
		fragment := z.Fragment
		if u.Fragment != "" {
			fragment = u.Fragment
		}
		y := &url.URL{
			Scheme:   z.Scheme,
			Opaque:   opaque,
			User:     user,
			Host:     host,
			Path:     pstr,
			RawPath:  rawPath,
			RawQuery: q.Encode(),
			Fragment: fragment,
		}
		return strings.TrimPrefix(y.String(), "truncate://"), "", nil
	}
}

// GenOpaque generates a opaque file path DSN from the passed URL.
func GenOpaque(u *URL) (string, string, error) {
	if u.Opaque == "" {
		return "", "", ErrMissingPath
	}
	return u.Opaque + genQueryOptions(u.Query()), "", nil
}

// GenAvatica generates an avatica DSN from the passed URL.
//
// Targets [xo/dbimp/avatica], which reads an avatica:// URL and refuses any
// other scheme, and refuses a path. The user information and the query pass
// through as they were written. It adds no port, because the driver defaults
// to 8765, the port of an Avatica server (D34 and D47). The alias phoenix
// reaches the same driver.
//
// [xo/dbimp/avatica]: https://github.com/xo/dbimp
func GenAvatica(u *URL) (string, string, error) {
	return genRewrite(u, "avatica", "", u.RawQuery), "", nil
}

// GenArangoDB generates an arangodb DSN from the passed URL.
//
// Targets the driver planned in [xo/dbimp/arangodb], which is to read an
// arangodb:// URL and refuse any other scheme. The user information, the path
// and the query pass through as they were written. It adds no port, because
// the driver defaults to 8529 (D34).
//
// [xo/dbimp/arangodb]: https://github.com/xo/dbimp
func GenArangoDB(u *URL) (string, string, error) {
	return genRewrite(u, "arangodb", "", u.RawQuery), "", nil
}

// GenOpensearch generates a opensearch DSN from the passed URL.
//
// Targets the driver [xo/dbimp/opensearch], which reads a opensearch:// URL and refuses
// any other scheme. The URL has no path, because OpenSearch has no database to choose. The user information and the query pass through as
// they were written, and the driver refuses a key it does not know. It adds no
// port, because the driver has its own default, which tls=true does not change
// (D34 and D54).
//
// [xo/dbimp/opensearch]: https://github.com/xo/dbimp
func GenOpensearch(u *URL) (string, string, error) {
	return genRewrite(u, "opensearch", "", u.RawQuery), "", nil
}

// GenPinot generates a pinot DSN from the passed URL.
//
// Targets [xo/dbimp/pinot], which reads a pinot:// URL and refuses any other
// scheme, and refuses a path. The user information, the path and the query
// pass through as they were written. It adds no port, because the driver
// defaults to 8099, the port of a Pinot broker (D34 and D43).
//
// [xo/dbimp/pinot]: https://github.com/xo/dbimp
func GenPinot(u *URL) (string, string, error) {
	return genRewrite(u, "pinot", "", u.RawQuery), "", nil
}

// GenRqlite generates a rqlite DSN from the passed URL.
//
// Targets [xo/dbimp/rqlite], which reads a rqlite:// URL and refuses any
// other scheme, and refuses a path. The user information, the path and the
// query pass through as they were written. It adds no port, because the
// driver defaults to 4001, the port of the HTTP API of rqlite (D34 and D44).
//
// [xo/dbimp/rqlite]: https://github.com/xo/dbimp
func GenRqlite(u *URL) (string, string, error) {
	return genRewrite(u, "rqlite", "", u.RawQuery), "", nil
}

// GenCassandra generates a cassandra DSN from the passed URL.
//
// Targets [xo/cassandra], which reads a cassandra:// URL with net/url. The
// scheme is always cassandra, whichever alias was parsed, so cql:// and
// scylla:// reach the driver as cassandra://, which is the only scheme it reads.
// The user information and the path, which is the keyspace, pass through, and
// so does the query, as it was written, because the driver takes a host key
// that can repeat. It adds no port, because gocql defaults to 9042 (D34 and
// D56).
//
// [xo/cassandra]: https://github.com/xo/cassandra
func GenCassandra(u *URL) (string, string, error) {
	return genRewrite(u, "cassandra", "", u.RawQuery), "", nil
}

// GenClickhouse generates a clickhouse DSN from the passed URL.
//
// Targets [xo/dbimp/clickhouse], which reads a clickhouse:// URL with net/url
// and speaks HTTP only. The user information, the path, which is the database,
// and the query pass through as they were written. The driver reads the tls
// key and refuses any other key. It adds no port, because the driver defaults
// to 8123, or 8443 with tls (D34). The transports +http and +https are gone,
// and so is the native protocol on 9000 (D53).
//
// [xo/dbimp/clickhouse]: https://github.com/xo/dbimp
func GenClickhouse(u *URL) (string, string, error) {
	return genRewrite(u, "clickhouse", "", u.RawQuery), "", nil
}

// GenCouchbase generates a couchbase DSN from the passed URL.
//
// Targets [xo/dbimp/couchbase], which reads a couchbase:// URL with net/url
// and refuses any other scheme. The user information, the path and the query
// pass through as they were written, and the driver refuses an unknown or
// repeated key, and a path other than "/". It adds no port, because the
// driver defaults to 8093, or 18093 with tls (D34).
//
// [xo/dbimp/couchbase]: https://github.com/xo/dbimp
func GenCouchbase(u *URL) (string, string, error) {
	return genRewrite(u, "couchbase", "", u.RawQuery), "", nil
}

// GenCockroachDB generates a cockroachdb DSN from the passed URL.
//
// CockroachDB speaks the wire protocol of PostgreSQL, so the DSN is the one
// [GenPgxFromURL] writes, with the default port 26257 and sslmode=disable. It
// returns pgx as the driver. The scheme has a Dialect of its own, because it
// is a product of its own.
func GenCockroachDB(u *URL) (string, string, error) {
	dsn, _, err := cockroachdb(u)
	return dsn, "pgx", err
}

// GenCrateDB generates a cratedb DSN from the passed URL.
//
// CrateDB speaks the wire protocol of PostgreSQL, so the DSN is the one
// [GenPgxFromURL] writes. It adds no port, because pgx defaults to 5432,
// which is the port of the PostgreSQL interface of CrateDB (D34). It returns
// pgx as the Go driver, as [GenCockroachDB] does.
func GenCrateDB(u *URL) (string, string, error) {
	dsn, _, err := cratedb(u)
	return dsn, "pgx", err
}

// Generators for products that speak the wire protocol of PostgreSQL.
var (
	cockroachdb = GenPgxFromURL("postgres://localhost:26257/?sslmode=disable")
	cratedb     = GenPgxFromURL("postgres://localhost/")
	questdb     = GenPgxFromURL("postgres://localhost:8812/")
)

// GenQuestDB generates a questdb DSN from the passed URL.
//
// QuestDB speaks the wire protocol of PostgreSQL, so the DSN is the one
// [GenPgxFromURL] writes, with the default port 8812, which is the port of
// its PostgreSQL interface. pgx would use 5432 (D34). It returns pgx as the
// Go driver, as [GenCrateDB] does.
func GenQuestDB(u *URL) (string, string, error) {
	dsn, _, err := questdb(u)
	return dsn, "pgx", err
}

// GenDrill generates a drill DSN from the passed URL.
//
// Targets the driver [xo/dbimp/drill], which reads a drill:// URL and refuses
// any other scheme. The URL has no path, and the schema is the key schema. The user information and the query pass through as
// they were written, and the driver refuses a key it does not know. It adds no
// port, because the driver has its own default, which tls=true does not change
// (D34 and D54).
//
// [xo/dbimp/drill]: https://github.com/xo/dbimp
func GenDrill(u *URL) (string, string, error) {
	return genRewrite(u, "drill", "", u.RawQuery), "", nil
}

// GenDruid generates a druid DSN from the passed URL.
//
// Targets the driver [xo/dbimp/druid], which reads a druid:// URL, refuses any
// other scheme, and refuses a path, because Druid has no database to choose.
// The user information and the query pass through as they were written. It
// adds no port, because the driver defaults to 8888, the port of the Druid
// Router (D34 and D48).
//
// [xo/dbimp/druid]: https://github.com/xo/dbimp
func GenDruid(u *URL) (string, string, error) {
	return genRewrite(u, "druid", "", u.RawQuery), "", nil
}

// GenDatabend generates a databend DSN from the passed URL.
//
// Targets the driver planned in [xo/dbimp/databend], which replaces
// databend-go and reads a databend:// URL and refuses any other scheme, so
// the scheme is always databend, whichever alias was parsed. The user
// information, the path, which names the database, and the query pass
// through as they were written. It adds no port, because the driver defaults
// to 8000, with TLS or without (D34 and D39).
//
// [xo/dbimp/databend]: https://github.com/xo/dbimp
func GenDatabend(u *URL) (string, string, error) {
	return genRewrite(u, "databend", "", u.RawQuery), "", nil
}

// GenDynamo generates a dynamodb DSN from the passed URL.
//
// Targets the driver [xo/dbimp/dynamodb], which reads a dynamodb:// URL. The
// host is the endpoint, such as dynamodb.us-east-1.amazonaws.com, and the
// region is the key region, which the driver requires. A host that is only a
// region, such as us-east-1, is the short form: GenDynamo writes the endpoint
// of the region, and names the region in the key when the URL has none (D62
// and D63). The user is the access key and the password is the secret key, and
// the signature needs both, so a URL without one returns [ErrMissingUser]. The
// driver speaks HTTPS unless the URL names tls=false, and refuses a path and
// any other key. The user information and the query pass through. It adds no
// port, because the driver uses the port of the scheme (D34 and D55).
//
// [xo/dbimp/dynamodb]: https://github.com/xo/dbimp
func GenDynamo(u *URL) (string, string, error) {
	if u.User == nil {
		return "", "", ErrMissingUser
	}
	if p, _ := u.User.Password(); u.User.Username() == "" || p == "" {
		return "", "", ErrMissingUser
	}
	z, region := withAWSEndpoint(u, "dynamodb")
	rawQuery := u.RawQuery
	if region != "" && !u.Query().Has("region") {
		if rawQuery != "" {
			rawQuery += "&"
		}
		rawQuery += "region=" + region
	}
	return genRewrite(z, "dynamodb", "", rawQuery), "", nil
}

// regionPattern matches the name of a region of AWS: two letters, words of
// letters, and a number, such as us-east-1 and us-gov-west-1.
var regionPattern = regexp.MustCompile(`^[a-z]{2}(-[a-z]+)+-[0-9]+$`)

// withAWSEndpoint returns u with the endpoint of service when its host is only
// the name of a region, as service.region.amazonaws.com, with the region. It
// returns u and an empty region for any other host, and for a host with a port,
// which is a test endpoint (D63).
func withAWSEndpoint(u *URL, service string) (*URL, string) {
	host := strings.ToLower(u.Hostname())
	if u.Port() != "" || !regionPattern.MatchString(host) {
		return u, ""
	}
	z := *u
	z.Host = service + "." + host + ".amazonaws.com"
	return &z, host
}

// GenAthena generates an athena DSN from the passed URL.
//
// Targets the driver [xo/dbimp/athena], which reads an athena:// URL. The host
// is the endpoint, such as athena.us-east-1.amazonaws.com, and the driver reads
// the region from it. A host that is only a region, such as us-east-1, is the
// short form, and GenAthena writes the endpoint (D62 and D63). The path is the
// database, and the query takes workgroup, output, token and catalog. The user
// is the access key and the password is the secret key. The driver accepts a URL
// with neither, so GenAthena checks neither. A URL with no host returns
// [ErrMissingHost]. Everything else passes through as it was written (D59).
//
// [xo/dbimp/athena]: https://github.com/xo/dbimp
func GenAthena(u *URL) (string, string, error) {
	z, _ := withAWSEndpoint(u, "athena")
	return GenSchemeHost("athena")(z)
}

// GenCosmos generates a cosmos DSN from the passed URL.
//
// Targets the driver [xo/dbimp/cosmos], which reads a cosmos:// URL. The host
// is the account, such as account.documents.azure.com, and a name with no dot
// gets that suffix (D62). The user is any text, and the password is the master
// key of the account as base64 text, so a URL with no host returns
// [ErrMissingHost], and one with no password returns [ErrMissingUser]. The path is the database and the container, and the query
// takes tls, insecure, pagesize and partitionkey. Everything else passes through
// as it was written (D59).
//
// [xo/dbimp/cosmos]: https://github.com/xo/dbimp
func GenCosmos(u *URL) (string, string, error) {
	if u.Hostname() == "" {
		return "", "", ErrMissingHost
	}
	if u.User == nil {
		return "", "", ErrMissingUser
	}
	if p, _ := u.User.Password(); p == "" {
		return "", "", ErrMissingUser
	}
	return genSchemeSuffix("cosmos", ".documents.azure.com", true)(u)
}

// GenDatabricks generates a databricks DSN from the passed URL.
//
// Targets the driver [xo/dbimp/databricks], which reads a
// databricks://token:<access token>@host/<warehouse id> URL. The host is the
// workspace, and a name with no dot gets the suffix .cloud.databricks.com
// (D62). The password is the access token, and the driver accepts only the user
// token or no user, so a URL with no host returns [ErrMissingHost] and one with
// no password returns [ErrMissingUser]. The path is the id of the SQL warehouse,
// so a URL with no path returns [ErrMissingPath]. The query takes catalog, schema, timeout and tls, and
// everything else passes through as it was written (D61).
//
// [xo/dbimp/databricks]: https://github.com/xo/dbimp
func GenDatabricks(u *URL) (string, string, error) {
	if u.Hostname() == "" {
		return "", "", ErrMissingHost
	}
	if u.User == nil {
		return "", "", ErrMissingUser
	}
	if p, _ := u.User.Password(); p == "" {
		return "", "", ErrMissingUser
	}
	if strings.Trim(u.Path, "/") == "" {
		return "", "", ErrMissingPath
	}
	return genSchemeSuffix("databricks", ".cloud.databricks.com", true)(u)
}

// GenElasticsearch generates a elasticsearch DSN from the passed URL.
//
// Targets the driver [xo/dbimp/elasticsearch], which reads a elasticsearch:// URL and refuses
// any other scheme. The URL has no path, because Elasticsearch has no database to choose. The user information and the query pass through as
// they were written, and the driver refuses a key it does not know. It adds no
// port, because the driver has its own default, which tls=true does not change
// (D34 and D54).
//
// [xo/dbimp/elasticsearch]: https://github.com/xo/dbimp
func GenElasticsearch(u *URL) (string, string, error) {
	return genRewrite(u, "elasticsearch", "", u.RawQuery), "", nil
}

// GenExasol generates an exasol DSN from the passed URL.
//
// Targets the driver [xo/dbimp/exasol], which reads an
// exasol://user:password@host:port/schema URL. The user is required, so a URL
// with no user returns [ErrMissingUser]. The password and the schema, which is
// the path, are optional. The query takes tls, validateservercertificate,
// certificatefingerprint, compression, autocommit, fetchsize, querytimeout,
// clientname and protocol, and the driver refuses any other key and a repeated
// one. The user information, the path and the query pass through as they were
// written. It adds no port, because the driver defaults to 8563 (D34 and D66).
//
// [xo/dbimp/exasol]: https://github.com/xo/dbimp
func GenExasol(u *URL) (string, string, error) {
	if u.User == nil || u.User.Username() == "" {
		return "", "", ErrMissingUser
	}
	return genRewrite(u, "exasol", "", u.RawQuery), "", nil
}

// GenFirebird generates a firebird DSN from the passed URL.
func GenFirebird(u *URL) (string, string, error) {
	z := &url.URL{
		User:     u.User,
		Host:     u.Host,
		Path:     u.Path,
		RawPath:  u.RawPath,
		RawQuery: u.RawQuery,
		Fragment: u.Fragment,
	}
	return strings.TrimPrefix(z.String(), "//"), "", nil
}

// GenHive generates a hive DSN from the passed URL.
//
// Targets the driver [xo/dbimp/hive], which reads a
// hive://user:password@host:port/database?httpPath=cliservice URL and refuses
// any other scheme. The database in the path is optional. The user information,
// the path and the query pass through as they were written, and the driver
// refuses a key it does not know or a key that repeats. It has no key auth,
// service or transport, which gohive had, so dburl supplies none (D74). It adds
// no port, because the driver defaults to 10001, the HTTP port of Hive.
//
// [xo/dbimp/hive]: https://github.com/xo/dbimp
func GenHive(u *URL) (string, string, error) {
	return genRewrite(u, "hive", "", u.RawQuery), "", nil
}

// GenImpala generates a hive DSN for Impala from the passed URL.
//
// Impala is a flavor of the driver that [GenHive] targets, which tells the
// flavors apart from what the server says, so the DSN is the one GenHive
// writes. It returns hive as the name of the driver, because the driver
// registers one name (D74). The driver defaults to port 10001, which is the
// wrong port for Impala, so the scheme adds 28000, the port of its HTTP
// endpoint (D7).
func GenImpala(u *URL) (string, string, error) {
	return genRewrite(u, "hive", "28000", u.RawQuery), "hive", nil
}

// GenInfluxDB generates an influxdb DSN from the passed URL.
//
// Targets the driver in [xo/dbimp/influxdb], which reads an influxdb:// URL
// and refuses any other scheme. The user information, the path and the query
// pass through as they were written. It adds no driver option, so the driver
// reads sqlmode and version with its own defaults. See [GenInfluxQL].
//
// It adds no port, because the driver defaults to 8086 for version 1 and 2,
// and 8181 otherwise (D34).
//
// [xo/dbimp/influxdb]: https://github.com/xo/dbimp
func GenInfluxDB(u *URL) (string, string, error) {
	return genRewrite(u, "influxdb", "", u.RawQuery), "", nil
}

// GenInfluxQL generates an influxdb DSN for InfluxQL from the passed URL.
//
// It writes the DSN as [GenInfluxDB] does, and adds sqlmode=disable when the
// URL does not name sqlmode, so that the driver speaks InfluxQL. It returns
// influxdb as the Go driver, because one driver serves both schemes.
func GenInfluxQL(u *URL) (string, string, error) {
	q := u.RawQuery
	if !u.Query().Has("sqlmode") {
		if q != "" {
			q += "&"
		}
		q += "sqlmode=disable"
	}
	return genRewrite(u, "influxdb", "", q), "influxdb", nil
}

// GenLibsql generates a libsql DSN from the passed URL.
//
// Targets [xo/dbimp/libsql], which serves libSQL and Turso, reads a libsql://
// URL and refuses any other scheme, and refuses a path. The token is the
// password of the URL. The user information and the query pass through as
// they were written. It adds no port, because the driver defaults to 443 with
// TLS, which is on by default, and needs an explicit port with tls=false
// (D34 and D45).
//
// [xo/dbimp/libsql]: https://github.com/xo/dbimp
func GenLibsql(u *URL) (string, string, error) {
	return genRewrite(u, "libsql", "", u.RawQuery), "", nil
}

// GenMysql generates a mysql DSN from the passed URL.
//
// It adds no port, because go-sql-driver/mysql defaults to 3306 (D34).
func GenMysql(u *URL) (string, string, error) {
	return genMysql(u, "")
}

// GenTiDB generates a tidb DSN from the passed URL.
//
// It is the DSN of [GenMysql], with the default port 4000, which is the port
// of TiDB. go-sql-driver/mysql would use 3306 (D34).
func GenTiDB(u *URL) (string, string, error) {
	return genMysql(u, "4000")
}

// genMysql generates a mysql DSN from the passed URL, with the passed default
// port, which is empty when the driver's own default applies. It names mysql
// as the driver, for mysql and for memsql, tidb and vitess, which speak its
// wire protocol.
func genMysql(u *URL, defaultPort string) (string, string, error) {
	host, port, dbname := u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	// build dsn
	var dsn string
	if u.User != nil {
		if n := u.User.Username(); n != "" {
			if p, ok := u.User.Password(); ok {
				n += ":" + p
			}
			dsn += n + "@"
		}
	}
	// resolve path
	if u.Transport == "unix" {
		if host == "" {
			dbname = "/" + dbname
		}
		host, dbname = resolveSocket(u.files, path.Join(host, dbname))
		port = ""
	}
	// save host, port, dbname
	if u.hostPortDB == nil {
		u.hostPortDB = []string{host, port, dbname}
	}
	// if host or proto is not empty
	if u.Transport != "unix" {
		if host == "" {
			host = "localhost"
		}
		if port == "" {
			port = defaultPort
		}
	}
	if port != "" {
		port = ":" + port
	}
	// add proto and database
	dsn += u.Transport + "(" + host + port + ")" + "/" + dbname
	return dsn + genQueryOptions(u.Query()), "mysql", nil
}

// GenNeo4j generates a neo4j DSN from the passed URL.
//
// Targets [xo/dbimp/neo4j], which reads a neo4j:// URL with net/url and
// refuses any other scheme. The path names the database, and the driver
// reads an empty path as the database neo4j. The user information, the path
// and the query pass through as they were written. It adds no port, because
// the driver defaults to 7474, or 7473 with tls (D34).
//
// [xo/dbimp/neo4j]: https://github.com/xo/dbimp
func GenNeo4j(u *URL) (string, string, error) {
	return genRewrite(u, "neo4j", "", u.RawQuery), "", nil
}

// GenOdbc generates an odbc DSN from the passed URL.
//
// Targets [xo/odbc], which reads an odbc+<driver>:// URL, so the URL passes
// through with its user information, host, port, path and query. The driver
// writes the connection string from it, and quotes a value that holds a ; or
// a brace (D52). GenOdbc adds no host, no port and no option, because the ODBC
// driver that the user installed owns each default (D34).
//
// A query key that starts with a prefix in [OdbcIgnoreQueryPrefixes] is
// dropped, so a client can keep its own options out of the DSN. A URL with no
// driver, such as odbc://host/db, returns [ErrMissingDriver].
//
// [xo/odbc]: https://github.com/xo/odbc
func GenOdbc(u *URL) (string, string, error) {
	if u.Transport == "" || u.Transport == "tcp" || u.Transport == "unix" {
		return "", "", ErrMissingDriver
	}
	q := u.Query()
	for k := range q {
		if hasPrefix(strings.ToLower(k), OdbcIgnoreQueryPrefixes) {
			delete(q, k)
		}
	}
	z := &url.URL{
		Scheme:   "odbc+" + u.Transport,
		User:     u.User,
		Host:     u.Host,
		Path:     u.Path,
		RawPath:  u.RawPath,
		RawQuery: q.Encode(),
	}
	return z.String(), "", nil
}

// GenK8s generates a k8s DSN from the passed URL.
//
// A k8s URL reaches a database through a Kubernetes port-forward, as
// k8s+postgres://user:pass@pod.namespace/dbname?context=prod. The part after
// the + is the optional type, which is a database scheme or an operator
// profile, and it is the Transport of the URL, as the driver is for [GenOdbc].
// A URL with no type, such as k8s://pod.namespace/dbname, has an empty
// Transport, which [Parse] sets for it. [xo/dbfwd] then finds the type from the
// cluster, and it owns the map of an operator
// profile to a database scheme (D73).
//
// [Parse] only reads the URL. It never opens the forward, so the DSN is empty,
// because it could hold a password and nothing reads it, and [Open] returns
// [ErrUnresolvedForward] for the URL. A caller reads the fields of the [URL]
// and calls its String method to show it.
//
// A URL with no host returns [ErrMissingHost]. A type of tcp or unix, or an
// empty one, such as k8s+tcp://, returns [ErrInvalidTransportProtocol], because
// none of them is a database type.
//
// [xo/dbfwd]: https://github.com/xo/dbfwd
func GenK8s(u *URL) (string, string, error) {
	switch {
	case u.Hostname() == "":
		return "", "", ErrMissingHost
	case u.Transport == "tcp" || u.Transport == "unix",
		u.Transport == "" && strings.Contains(u.OriginalScheme, "+"):
		return "", "", ErrInvalidTransportProtocol
	}
	return "", "", nil
}

// GenOracle generates an oracle DSN from the passed URL.
//
// Targets the driver [xo/oracle], which reads an
// oracle://user:password@host:port/service/instance URL. The first path
// segment is the service name, and the second is the instance name and is
// optional. A / in a service name must be written as %2F, and the path passes
// through with its escaping. The port defaults to 1521. The query passes through
// as it was written, because the driver reads a key that is given more than
// once, such as server, and it refuses a key it does not know (D69).
//
// [xo/oracle]: https://github.com/xo/oracle
func GenOracle(u *URL) (string, string, error) {
	return genRewrite(u, "oracle", "1521", u.RawQuery), "", nil
}

// GenPgx generates a pgx DSN from the passed URL.
//
// Targets [jackc/pgx/v5/stdlib], which reads a postgres:// URL with the same
// rules as libpq. Every component is percent-encoded, a space as %20, because
// the driver rejects a raw space and reads a + as itself. A unix socket
// directory cannot be a URL host, so it is passed as the host query option.
//
// GenPgx supplies no default host and no default port, so the driver reads
// PGHOST and then its socket default. See [GenPgxFromURL] for one that does.
//
// See [GenPostgres], which lib/pq uses instead.
//
// [jackc/pgx/v5/stdlib]: https://github.com/jackc/pgx
func GenPgx(u *URL) (string, string, error) {
	return genPgx(u, "", "", nil)
}

// GenPgxFromURL returns a func that generates a pgx DSN, taking the default
// host, port and query options from the passed URL. The parsed URL overrides
// each one it carries, as with [GenFromURL].
//
// Use it in place of GenFromURL for a scheme whose driver is pgx, because
// GenFromURL writes a space in a query option as a +, which pgx reads as
// itself.
func GenPgxFromURL(urlstr string) func(*URL) (string, string, error) {
	z, err := url.Parse(urlstr)
	if err != nil {
		panic(err)
	}
	return func(u *URL) (string, string, error) {
		return genPgx(u, z.Hostname(), z.Port(), z.Query())
	}
}

// genPgx generates a pgx DSN from the passed URL and defaults, and names pgx
// as the driver. See [GenPgx].
func genPgx(u *URL, defHost, defPort string, defQuery url.Values) (string, string, error) {
	host, port, dbname := u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	if host == "." {
		return "", "", ErrRelativePathNotSupported
	}
	// resolve path
	if u.Transport == "unix" {
		if host == "" {
			dbname = "/" + dbname
		}
		host, port, dbname = resolveDir(u.files, path.Join(host, dbname))
	} else {
		if host == "" {
			host = defHost
		}
		if port == "" {
			port = defPort
		}
	}
	// save host, port, dbname
	if u.hostPortDB == nil {
		u.hostPortDB = []string{host, port, dbname}
	}
	// the parsed URL overrides each default option it carries
	q := make(url.Values)
	for k, v := range defQuery {
		q[k] = v
	}
	for k, v := range u.Query() {
		q[k] = v
	}
	// a socket directory is not a URL host
	if u.Transport == "unix" {
		q.Set("host", host)
		q.Set("port", port)
		host, port = "", ""
	}
	dsn := "postgres://"
	if u.User != nil {
		dsn += escapePgx(u.User.Username())
		if pass, _ := u.User.Password(); pass != "" {
			dsn += ":" + escapePgx(pass)
		}
		dsn += "@"
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	dsn += host
	if port != "" {
		dsn += ":" + port
	}
	if dbname != "" {
		dsn += "/" + escapePgx(dbname)
	}
	keys := make([]string, 0, len(q))
	for k, v := range q {
		if strings.Join(v, ",") != "" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(dsn)
	for i, k := range keys {
		sep := "&"
		if i == 0 {
			sep = "?"
		}
		b.WriteString(sep + escapePgx(k) + "=" + escapePgx(strings.Join(q[k], ",")))
	}
	return b.String(), "pgx", nil
}

// escapePgx percent-encodes a pgx URL component, writing a space as %20.
func escapePgx(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// GenPq generates a pq DSN from the passed URL.
//
// It is the DSN of [GenPostgres], and it names postgres as the driver, which
// is the name that lib/pq registers.
func GenPq(u *URL) (string, string, error) {
	dsn, _, err := GenPostgres(u)
	return dsn, "postgres", err
}

// GenPostgres generates a postgres DSN from the passed URL.
//
// Targets [lib/pq], which reads the keyword/value form. A value holding a
// space, a quote or a backslash is quoted, as the parser requires.
//
// See [GenPgx], which postgres uses instead, and [GenPq], which names the
// driver for the pq scheme.
//
// [lib/pq]: https://github.com/lib/pq
func GenPostgres(u *URL) (string, string, error) {
	host, port, dbname := u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	if host == "." {
		return "", "", ErrRelativePathNotSupported
	}
	// resolve path
	if u.Transport == "unix" {
		if host == "" {
			dbname = "/" + dbname
		}
		host, port, dbname = resolveDir(u.files, path.Join(host, dbname))
	}
	// build q
	q := u.Query()
	q.Set("host", host)
	q.Set("port", port)
	q.Set("dbname", dbname)
	// add user/pass
	if u.User != nil {
		q.Set("user", u.User.Username())
		pass, _ := u.User.Password()
		q.Set("password", pass)
	}
	// save host, port, dbname
	if u.hostPortDB == nil {
		u.hostPortDB = []string{host, port, dbname}
	}
	for k, v := range q {
		q[k] = []string{quotePostgres(strings.Join(v, ","))}
	}
	return genOptions(q, "", "=", " ", ",", true, nil, nil), "", nil
}

// GenSolr generates a solr DSN from the passed URL.
//
// Targets the driver [xo/dbimp/solr], which reads a solr:// URL and refuses
// any other scheme. The path is the name of one collection, and it is optional. The user information and the query pass through as
// they were written, and the driver refuses a key it does not know. It adds no
// port, because the driver has its own default, which tls=true does not change
// (D34 and D54).
//
// [xo/dbimp/solr]: https://github.com/xo/dbimp
func GenSolr(u *URL) (string, string, error) {
	return genRewrite(u, "solr", "", u.RawQuery), "", nil
}

// GenSnowflake generates a snowflake DSN from the passed URL.
//
// Targets [xo/dbimp/snowflake], which reads a snowflake:// URL. The host is
// the full host of the account, such as org-account.snowflakecomputing.com,
// and the driver refuses a host that does not end that way. The user is the
// login user, and the password is the private key of the user, as the base64url
// text of its PKCS8 DER bytes. The key is the only way to sign in, so a URL with
// no host, no user or no password returns [ErrMissingHost] or [ErrMissingUser].
// A host that does not end that way, has no port and is not an IP address is
// an account name, such as org-account, and GenSnowflake adds the suffix (D58).
// The path holds the database and the schema, and the query takes role,
// warehouse, timeout and timezone. Each one passes through as it was written,
// and the driver refuses any other key. It adds no port, because the driver
// uses 443 (D34 and D58).
//
// [xo/dbimp/snowflake]: https://github.com/xo/dbimp
func GenSnowflake(u *URL) (string, string, error) {
	if u.Hostname() == "" {
		return "", "", ErrMissingHost
	}
	if u.User == nil {
		return "", "", ErrMissingUser
	}
	if p, _ := u.User.Password(); u.User.Username() == "" || p == "" {
		return "", "", ErrMissingUser
	}
	return genRewrite(withHostSuffix(u, snowflakeSuffix, false), "snowflake", "", u.RawQuery), "", nil
}

// snowflakeSuffix ends the host of every Snowflake account.
const snowflakeSuffix = ".snowflakecomputing.com"

// GenSpanner generates a spanner DSN from the passed URL.
//
// Targets [xo/dbimp/spanner]. The URL is
// spanner://host:port/project/instance/database?credential_file=/key.json, and
// it passes through with its user information and its whole query as they were
// written (D60 and D63). An empty host leaves the endpoint to the driver, as spanner:///p/i/d
// does, so GenSpanner adds no host. [Parse] reads a URL with no host and a path
// as a unix socket, so the scheme accepts that transport, and a spanner+unix URL
// is refused here. The path must name all three parts (D35).
//
// [xo/dbimp/spanner]: https://github.com/xo/dbimp
func GenSpanner(u *URL) (string, string, error) {
	if strings.Contains(u.OriginalScheme, "+") {
		return "", "", ErrInvalidTransportProtocol
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", ErrMissingPath
	}
	var b strings.Builder
	b.WriteString("spanner://")
	if u.User != nil {
		b.WriteString(u.User.String() + "@")
	}
	b.WriteString(u.Host)
	b.WriteString(u.EscapedPath())
	if u.RawQuery != "" {
		b.WriteString("?" + u.RawQuery)
	}
	return b.String(), "", nil
}

// GenModernCSqlite generates a modernc.org/sqlite DSN from the passed URL. It is
// [GenOpaque], and it names the driver sqlite, which is the name that
// modernc.org/sqlite registers with database/sql (D67).
func GenModernCSqlite(u *URL) (string, string, error) {
	dsn, _, err := GenOpaque(u)
	return dsn, "sqlite", err
}

// GenSqlserver generates a sqlserver DSN from the passed URL.
//
// A URL for azuresql, by its scheme or by the key fedauth, can name a server
// with no dot, such as myserver, and GenSqlserver adds .database.windows.net to
// it. A host with a port is left as it is (D62 and D63).
func GenSqlserver(u *URL) (string, string, error) {
	driver := "sqlserver"
	if strings.Contains(strings.ToLower(u.Scheme), "azuresql") ||
		u.Query().Get("fedauth") != "" {
		driver = "azuresql"
		u = withHostSuffix(u, ".database.windows.net", true)
	}
	z := &url.URL{
		Scheme:   "sqlserver",
		Opaque:   u.Opaque,
		User:     u.User,
		Host:     u.Host,
		Path:     u.Path,
		RawQuery: u.RawQuery,
		Fragment: u.Fragment,
	}
	if z.Host == "" {
		z.Host = "localhost"
	}
	v := strings.Split(strings.TrimPrefix(z.Path, "/"), "/")
	if n, q := len(v), z.Query(); !q.Has("database") && n != 0 && len(v[0]) != 0 {
		q.Set("database", v[n-1])
		z.Path, z.RawQuery = "/"+strings.Join(v[:n-1], "/"), q.Encode()
	}
	return z.String(), driver, nil
}

// GenSurrealDB generates a surrealdb DSN from the passed URL.
//
// Targets [xo/dbimp/surrealdb], which reads a surrealdb:// URL with net/url
// and refuses any other scheme. The path names the namespace and the
// database, as /namespace/database, and passes through with its escaping. The
// user information and the query pass through as they were written. It adds
// no port, because the driver defaults to 8000 (D34). A path that does not
// name both returns [ErrMissingPath] (D38).
//
// [xo/dbimp/surrealdb]: https://github.com/xo/dbimp
func GenSurrealDB(u *URL) (string, string, error) {
	// the driver needs both the namespace and the database (D38)
	ns, db, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	if ns == "" || db == "" {
		return "", "", ErrMissingPath
	}
	return genRewrite(u, "surrealdb", "", u.RawQuery), "", nil
}

// GenTrino generates a trino DSN from the passed URL.
//
// Targets [xo/dbimp/trino], which serves Trino and Presto, registers the name
// trino, reads a trino:// URL and refuses any other scheme. The path names the
// catalog and the schema, and each is optional. The path and the query pass
// through as they were written. It adds no port, because the driver defaults
// to 8080, and to 8443 with tls (D34).
//
// Two things are written for the scheme (D50):
//
//   - The driver requires a user, and a server that does no authentication
//     accepts any name, so a URL with no user gets the user "user", as it
//     always did. This is an exception to rule 10.
//   - The scheme chooses the flavor: the key flavor is trino unless the URL
//     names it, so the driver does not ask the server, and presto:// against a
//     Trino server fails and does not act as Trino. This is an exception to
//     rule 7, as sqlmode=disable is for influxql (D29).
//
// The driver reads TLS from the tls key and never from the scheme, as every
// dbimp driver does, so no alias of the scheme means HTTPS.
//
// [xo/dbimp/trino]: https://github.com/xo/dbimp
func GenTrino(u *URL) (string, string, error) {
	return genTrino(u, "trino")
}

// GenPresto generates a trino DSN for Presto from the passed URL.
//
// Presto is a flavor of the driver that [GenTrino] targets. The DSN is the one
// GenTrino writes, with the key flavor set to presto, and the Dialect is
// presto. It returns trino as the name of the driver, because the driver
// registers one name (D50).
func GenPresto(u *URL) (string, string, error) {
	dsn, _, err := genTrino(u, "presto")
	return dsn, "trino", err
}

// genTrino writes the DSN for the flavor of the scheme. See [GenTrino].
func genTrino(u *URL, flavor string) (string, string, error) {
	z := *u
	if z.User == nil {
		z.User = url.User("user")
	}
	rawQuery := u.RawQuery
	if !u.Query().Has("flavor") {
		if rawQuery != "" {
			rawQuery += "&"
		}
		rawQuery += "flavor=" + flavor
	}
	return genRewrite(&z, "trino", "", rawQuery), "", nil
}

// GenVoltdb generates a voltdb DSN from the passed URL.
func GenVoltdb(u *URL) (string, string, error) {
	host, port := "localhost", "21212"
	if h := u.Hostname(); h != "" {
		host = h
	}
	if p := u.Port(); p != "" {
		port = p
	}
	return host + ":" + port, "", nil
}

// tlsOption reads the tls option of u, with def as the value when it is not
// named, and returns it with the raw query that has no tls key. The driver
// that [GenYDB] targets does not know the key, so it is removed.
// A value that strconv.ParseBool refuses, and a key given twice, return
// [ErrInvalidQuery]. The dbimp drivers read tls in the same way (D51).
func tlsOption(u *URL, def bool) (bool, string, error) {
	q := u.Query()
	vals, ok := q["tls"]
	if !ok {
		return def, u.RawQuery, nil
	}
	if len(vals) != 1 {
		return false, "", fmt.Errorf("%w: tls is given %d times", ErrInvalidQuery, len(vals))
	}
	tls, err := strconv.ParseBool(vals[0])
	if err != nil {
		return false, "", fmt.Errorf("%w: tls %q", ErrInvalidQuery, vals[0])
	}
	q.Del("tls")
	return tls, q.Encode(), nil
}

// GenMaxCompute generates a maxcompute DSN from the passed URL.
//
// Targets the driver [xo/dbimp/maxcompute], which reads a
// maxcompute://id:key@host/project URL. The user is the access key id and the
// password is the access key secret, so a URL with no password returns
// [ErrMissingUser]. The path is the project, so a URL with no path returns
// [ErrMissingPath], and a URL with no host returns [ErrMissingHost]. The host is
// service.<region>.maxcompute.aliyun.com, and the driver reads the region from
// it, or from the region option when the host has another form. The tls option
// passes through to the driver, and the endpoint path /api is the driver's
// (D68).
//
// [xo/dbimp/maxcompute]: https://github.com/xo/dbimp
func GenMaxCompute(u *URL) (string, string, error) {
	if err := requireHostKeyPath(u); err != nil {
		return "", "", err
	}
	return genRewrite(u, "maxcompute", "", u.RawQuery), "", nil
}

// tablestoreSuffix is the suffix of a public Tablestore host, which is
// <instance>.<region>.ots.aliyuncs.com.
const tablestoreSuffix = ".ots.aliyuncs.com"

// GenTableStore generates a tablestore DSN from the passed URL.
//
// Targets the driver [xo/dbimp/tablestore], which reads a
// tablestore://id:secret@host/instance URL. The user is the access key id and
// the password is the access key secret, so a URL with no password returns
// [ErrMissingUser]. The path is the instance, so a URL with no path returns
// [ErrMissingPath], and a URL with no host returns [ErrMissingHost]. A host that
// is <instance>.<region> gets the suffix .ots.aliyuncs.com, and a host with no
// dot, such as localhost, does not (D68). The tls option passes through to the
// driver.
//
// [xo/dbimp/tablestore]: https://github.com/xo/dbimp
func GenTableStore(u *URL) (string, string, error) {
	if err := requireHostKeyPath(u); err != nil {
		return "", "", err
	}
	if strings.Contains(u.Hostname(), ".") {
		u = withHostSuffix(u, tablestoreSuffix, false)
	}
	return genRewrite(u, "tablestore", "", u.RawQuery), "", nil
}

// requireHostKeyPath returns the error for a URL that has no host, no access key
// id, no access key secret or no path, in that order. The Alibaba schemes
// ([GenMaxCompute] and [GenTableStore]) need all four, and the drivers do not
// read the environment (D68).
func requireHostKeyPath(u *URL) error {
	if u.Hostname() == "" {
		return ErrMissingHost
	}
	if u.User == nil {
		return ErrMissingUser
	}
	if p, _ := u.User.Password(); p == "" || u.User.Username() == "" {
		return ErrMissingUser
	}
	if strings.Trim(u.Path, "/") == "" {
		return ErrMissingPath
	}
	return nil
}

// GenYDB generates a ydb dsn from the passed URL.
//
// Targets [ydb-platform/ydb-go-sdk/v3], which reads TLS from the scheme: grpcs
// is secure and grpc is not. The tls option chooses it, and is false by
// default. With tls=true the scheme is grpcs and the default port is 2135, and
// otherwise they are grpc and 2136. The aliases yds and ydbs are gone (D51).
//
// [ydb-platform/ydb-go-sdk/v3]: https://github.com/ydb-platform/ydb-go-sdk
func GenYDB(u *URL) (string, string, error) {
	tls, rawQuery, err := tlsOption(u, false)
	if err != nil {
		return "", "", err
	}
	scheme, host, port := "grpc", "localhost", "2136"
	if tls {
		scheme, port = "grpcs", "2135"
	}
	if h := u.Hostname(); h != "" {
		host = h
	}
	if p := u.Port(); p != "" {
		port = p
	}
	var userpass string
	if u.User != nil {
		userpass = u.User.String() + "@"
	}
	q, _ := url.ParseQuery(rawQuery)
	s := scheme + "://" + userpass + host + ":" + port + "/" + strings.TrimPrefix(u.Path, "/")
	return s + genOptions(q, "?", "=", "&", ",", true, nil, nil), "", nil
}

// GenDuckDB generates a duckdb dsn from the passed URL.
func GenDuckDB(u *URL) (string, string, error) {
	// Same as GenOpaque but accepts empty path which refers to in-memory DB
	return u.Opaque + genQueryOptions(u.Query()), "", nil
}

// quotePostgres quotes a keyword/value connection string value that holds a
// space, a quote or a backslash. An empty value is left empty, so that
// genOptions skips it.
func quotePostgres(s string) string {
	if !strings.ContainsAny(s, `'\`) && strings.IndexFunc(s, unicode.IsSpace) == -1 {
		return s
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

// genQueryOptions generates standard query options.
func genQueryOptions(q url.Values) string {
	if s := q.Encode(); s != "" {
		return "?" + s
	}
	return ""
}

// genOptions takes URL values and generates options.
//
// Each name and value is joined by assign, each pair is separated by sep, and
// joiner comes before the first pair. A value holding more than one entry is
// joined by valSep. A key listed in ignore, or that starts with a prefix in
// ignorePrefixes, is skipped. When skipWhenEmpty is true, a key with an empty
// value is skipped.
//
// For example, an ODBC style connection string is built like this:
//
//	genOptions(u.Query(), "", "=", ";", ",", true, nil, nil)
func genOptions(q url.Values, joiner, assign, sep, valSep string, skipWhenEmpty bool, ignore, ignorePrefixes []string) string {
	if len(q) == 0 {
		return ""
	}
	// make ignore map
	ig := make(map[string]bool, len(ignore))
	for _, v := range ignore {
		ig[strings.ToLower(v)] = true
	}
	// sort keys
	s := make([]string, len(q))
	var i int
	for k := range q {
		s[i] = k
		i++
	}
	sort.Strings(s)
	var opts []string
	for _, k := range s {
		if s := strings.ToLower(k); !ig[s] && !hasPrefix(s, ignorePrefixes) {
			val := strings.Join(q[k], valSep)
			if !skipWhenEmpty || val != "" {
				if val != "" {
					val = assign + val
				}
				opts = append(opts, k+val)
			}
		}
	}
	if len(opts) != 0 {
		return joiner + strings.Join(opts, sep)
	}
	return ""
}

// hasPrefix returns true when s begins with any listed prefix.
func hasPrefix(s string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}
