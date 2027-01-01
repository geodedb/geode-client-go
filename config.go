package geode

import (
	"context"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"geodedb.com/geode/internal/redact"
	"geodedb.com/geode/internal/validate"
)

// TransportType specifies the transport protocol to use.
type TransportType int

const (
	// TransportQUIC uses QUIC transport with TLS 1.3 (default).
	TransportQUIC TransportType = iota

	// TransportGRPC uses gRPC transport.
	TransportGRPC
)

// String returns the string representation of the transport type.
func (t TransportType) String() string {
	switch t {
	case TransportQUIC:
		return "quic"
	case TransportGRPC:
		return "grpc"
	default:
		return constUnknown
	}
}

const (
	// DefaultPort is the default Geode server port for QUIC.
	DefaultPort = "3141"

	// DefaultGRPCPort is the default Geode server port for gRPC.
	DefaultGRPCPort = "50051"

	// DefaultPageSize is the default number of rows per page.
	DefaultPageSize = 1000

	// MaxPageSize is the maximum allowed page size.
	// This prevents potential DoS via memory exhaustion with extremely large page sizes.
	MaxPageSize = 100000

	// DefaultHelloName is the default client name sent in HELLO.
	DefaultHelloName = "geode-go"

	// DefaultHelloVersion is the default client version sent in HELLO.
	DefaultHelloVersion = "0.1"

	// DefaultConformance is the default GQL conformance level.
	DefaultConformance = "min"

	// MaxQueryLength is the maximum allowed query length.
	MaxQueryLength = 1 << 20 // 1MB

	// DSN query parameter keys.
	paramTLS = "tls"

	// DSN keys of the second-factor credentials.
	paramTOTPCode     = "totp_code"
	paramRecoveryCode = "recovery_code"

	// constLocalhost is the default loopback hostname used in default configs.
	constLocalhost = "localhost"

	// constFieldHost is the field name for host-related config errors.
	constFieldHost = "host"

	// constMsgHostRequired is the error message when the host is missing.
	constMsgHostRequired = "host is required"

	// constParamPageSize is the DSN/query-param key for the page size.
	constParamPageSize = "page_size"

	// constMsgMustBePositiveInteger is the error message for non-positive integer params.
	constMsgMustBePositiveInteger = "must be a positive integer"

	// constUnknown is the fallback string for unrecognised variants.
	constUnknown = "unknown"
)

// Config holds the configuration for a Geode connection.
type Config struct {
	// Transport specifies the transport protocol (QUIC or gRPC).
	Transport TransportType

	// Host is the server hostname or IP address.
	Host string

	// Port is the server port.
	Port string

	// Username for authentication.
	Username string

	// Password for authentication.
	Password string

	// Tenant is the tenant identifier sent in HELLO (tenant_id). When set, the
	// connection is bound to this tenant for multi-tenant isolation; when empty,
	// the server places the connection on its default tenant.
	//
	// Tune via DSN: `?tenant=acme`.
	Tenant string

	// Role is the FLE (field-level encryption) role sent in HELLO. When set, the
	// server uses it for field-level access control; when empty, no role is sent.
	//
	// Tune via DSN: `?role=analyst`.
	Role string

	// TOTPCode is a six-digit second-factor code sent in HELLO for a user with
	// MFA enabled. A code expires after about 90 seconds, so it only suits a
	// connection opened straight away; anything that opens connections later
	// (pools, reconnects) needs TOTPProvider. Never log it.
	//
	// Tune via DSN: `?totp_code=123456`.
	TOTPCode string

	// RecoveryCode is a single-use MFA recovery code sent in HELLO instead of
	// a TOTP code. Because it works once, a config that carries one does not
	// use the shared QUIC pool (which performs more than one HELLO), and only
	// the first connection opened from it can log in. It cannot be combined
	// with TOTPCode or TOTPProvider. Never log it.
	//
	// Tune via DSN: `?recovery_code=...`.
	RecoveryCode string

	// TOTPProvider, when set, is called for a fresh TOTP code before every
	// HELLO, and takes precedence over TOTPCode. One new connection can perform
	// more than one HELLO, and HELLOs can run concurrently, so it must be safe
	// for concurrent use. It must return promptly, honor ctx, and not use the
	// pool or DB it is authenticating. An empty code sends no second factor.
	TOTPProvider func(ctx context.Context) (string, error)

	// ReadOnly refuses mutating statements. The driver classifies and
	// refuses them before the wire (ErrReadOnly) AND sets
	// ExecuteRequest.read_only so the engine refuses them too
	// (GQLSTATE 42501). Set via DSN ?read_only=true.
	ReadOnly bool

	// StrictTenancy asserts the client intends to run against a
	// strict-tenancy engine. It does not enable strict tenancy server-side
	// (that is --strict-tenancy / GEODE_STRICT_TENANCY); it makes the
	// client refuse to connect without a concrete tenant. Set via DSN
	// ?strict_tenancy=true.
	StrictTenancy bool

	// PageSize is the number of rows to fetch per page.
	PageSize int

	// HelloName is the client name sent in HELLO.
	HelloName string

	// HelloVersion is the client version sent in HELLO.
	HelloVersion string

	// Conformance is the GQL conformance level.
	Conformance string

	// TLS configuration
	TLSCA   string // Path to CA certificate
	TLSCert string // Path to client certificate (for mTLS)
	TLSKey  string // Path to client private key (for mTLS)

	// TLSDisabled disables TLS entirely (plaintext gRPC, for testing only).
	TLSDisabled bool

	// InsecureSkipVerify allows skipping TLS verification (for testing only).
	// This should never be used in production.
	InsecureSkipVerify bool

	// ConnectTimeout is the maximum time to wait for a connection.
	// Zero means no timeout. This helps prevent connection storms.
	// For rate limiting, use database/sql's connection pool settings:
	//   db.SetMaxOpenConns(n) - limits concurrent connections
	//   db.SetMaxIdleConns(n) - limits idle connections
	//   db.SetConnMaxLifetime(d) - limits connection age
	//   db.SetConnMaxIdleTime(d) - limits idle time
	ConnectTimeout int // in seconds, 0 = no timeout

	// Graph is the name of the graph to select after connecting.
	// When set, the driver automatically executes
	// CREATE GRAPH IF NOT EXISTS <graph> and USE GRAPH <graph>
	// after the HELLO handshake. This ensures every pooled connection
	// targets the correct graph without manual initialization.
	Graph string

	// PoolSize is the maximum number of underlying QUIC connections in the
	// shared pool that streams multiplex over.  Each `db.Conn(ctx)` returns
	// a stream-level handle on one of these QUIC connections, so the
	// effective parallelism of concurrent transactions is bounded by this
	// pool size when callers pin many sql.Conn handles.  Zero or negative
	// values fall back to DefaultQUICPoolSize.
	//
	// Tune via DSN: `?pool_size=16`.
	PoolSize int

	// MaxStreams bounds the total number of in-flight QUIC streams across
	// all pooled connections.  Stream creation blocks (context-aware) when
	// at this limit.  Zero or negative values fall back to DefaultMaxStreams.
	//
	// This is driver-side backpressure for applications that use
	// sql.Open("geode", dsn) directly without setting MaxOpenConns on the
	// *sql.DB they receive.  Geode 0.5.x's per-stream BufferedProtoReader
	// saturates around ~50 concurrent streams; the default (64) leaves a
	// modest spike margin without risking pollLoop overload.
	//
	// Tune via DSN: `?max_streams=64`.
	MaxStreams int

	// MaxStreamsPerConn bounds the number of concurrent in-flight QUIC streams
	// the driver multiplexes over a single QUIC connection.  Each request opens
	// its own independent stream; up to this many run concurrently on one
	// connection before the pool dials another.  Defaults to
	// DefaultMaxStreamsPerConn (8) when absent; non-positive values clamp to the
	// minimum of 1 (there must always be at least one stream per connection).
	//
	// A value of 1 reduces the pool to the legacy no-multiplex policy (one
	// in-flight stream per connection).  Requires the server to be started with
	// GEODE_QUIC_ENABLE_STREAM_MULTIPLEXING=1 for values > 1 to be honoured.
	//
	// Tune via DSN: `?max_streams_per_conn=8`.
	MaxStreamsPerConn int

	// HealthProbeInterval is how often the driver verifies its pooled QUIC
	// connections with a real network round trip, and therefore how long an
	// orphaned connection can survive in the pool.
	//
	// The local liveness check (isQUICConnAlive) reads the quic.Conn context
	// and performs no I/O, so a connection orphaned by a server restart still
	// looks alive: the server no longer recognises its connection ID, drops its
	// packets, and every operation on it blocks for the caller's full deadline
	// instead of failing. The probe is what turns that into a prompt eviction.
	//
	// Zero disables probing entirely. ParseDSN defaults it to
	// DefaultHealthProbeInterval; a Config assembled programmatically keeps
	// whatever the caller set, including zero (see NewConnector).
	//
	// Tune via DSN: `?health_probe_ms=1000` (0 disables).
	HealthProbeInterval time.Duration
}

// Addr returns the server address in host:port format.
func (c *Config) Addr() string {
	return net.JoinHostPort(c.Host, c.Port)
}

// Clone returns a deep copy of the configuration.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	clone := *c
	return &clone
}

// FormatDSN serialises the Config back to a DSN string suitable for
// ParseDSN. It is the inverse of ParseDSN.
//
// Only non-default values are emitted as query parameters to keep the
// DSN minimal. Credentials are embedded in the userinfo segment
// (scheme://user:pass@host:port) which ParseDSN already handles.
// dsnTruthy reports whether a DSN query value means "on". Shared by every
// boolean DSN option so the accepted spellings cannot drift between them.
func dsnTruthy(val string) bool {
	switch val {
	case supportedTrue, "1", "yes", "on":
		return true
	default:
		return false
	}
}

// setQueryFlag sets key to "true" only when flag is set. Factored out of
// FormatDSN so each boolean DSN option costs no branch in that function — it
// was at the cyclomatic-complexity limit when strict_tenancy was added.
func setQueryFlag(q url.Values, key string, flag bool) {
	if flag {
		q.Set(key, supportedTrue)
	}
}

// setQueryValue sets key to val only when val is non-empty. Same motivation as
// setQueryFlag.
func setQueryValue(q url.Values, key, val string) {
	if val != "" {
		q.Set(key, val)
	}
}

func (c *Config) FormatDSN() string {
	scheme := c.Transport.String()

	host := net.JoinHostPort(c.Host, c.Port)

	q := url.Values{}
	if c.PageSize != 0 && c.PageSize != DefaultPageSize {
		q.Set(constParamPageSize, strconv.Itoa(c.PageSize))
	}
	if c.HelloName != "" && c.HelloName != DefaultHelloName {
		q.Set("hello_name", c.HelloName)
	}
	if c.HelloVersion != "" && c.HelloVersion != DefaultHelloVersion {
		q.Set("hello_ver", c.HelloVersion)
	}
	if c.Conformance != "" && c.Conformance != DefaultConformance {
		q.Set("conformance", c.Conformance)
	}
	setQueryValue(q, "ca", c.TLSCA)
	setQueryValue(q, "cert", c.TLSCert)
	setQueryValue(q, "key", c.TLSKey)
	setQueryFlag(q, "insecure_tls_skip_verify", c.InsecureSkipVerify)
	if c.TLSDisabled {
		q.Set("tls", "0")
	}
	setQueryValue(q, "graph", c.Graph)
	setQueryValue(q, "tenant", c.Tenant)
	setQueryValue(q, "role", c.Role)
	setQueryValue(q, paramTOTPCode, c.TOTPCode)
	setQueryValue(q, paramRecoveryCode, c.RecoveryCode)
	setQueryFlag(q, "read_only", c.ReadOnly)
	setQueryFlag(q, "strict_tenancy", c.StrictTenancy)
	if c.ConnectTimeout != 0 {
		q.Set("connect_timeout", strconv.Itoa(c.ConnectTimeout))
	}
	if c.PoolSize > 0 && c.PoolSize != DefaultQUICPoolSize {
		q.Set("pool_size", strconv.Itoa(c.PoolSize))
	}
	if c.MaxStreams > 0 && c.MaxStreams != DefaultMaxStreams {
		q.Set("max_streams", strconv.Itoa(c.MaxStreams))
	}
	if c.MaxStreamsPerConn > 0 && c.MaxStreamsPerConn != DefaultMaxStreamsPerConn {
		q.Set("max_streams_per_conn", strconv.Itoa(c.MaxStreamsPerConn))
	}
	// Emitted whenever it differs from the default, INCLUDING zero: zero means
	// "probing disabled", which is a real setting and not an absent one, so
	// omitting it would silently re-enable probing on a round trip through
	// String -> ParseDSN.
	if c.HealthProbeInterval != DefaultHealthProbeInterval {
		q.Set("health_probe_ms", strconv.FormatInt(c.HealthProbeInterval.Milliseconds(), 10))
	}

	var userinfo string
	switch {
	case c.Username != "" && c.Password != "":
		userinfo = url.UserPassword(c.Username, c.Password).String() + "@"
	case c.Username != "":
		userinfo = url.User(c.Username).String() + "@"
	case c.Password != "":
		// password-only: userinfo requires a username, so use query param
		q.Set("pass", c.Password)
	}

	dsn := scheme + "://" + userinfo + host
	if len(q) > 0 {
		dsn += "?" + q.Encode()
	}
	return dsn
}

// ParseDSN parses a data source name into a Config.
//
// See geode/docs/DSN.md for the complete DSN specification.
//
// Supported formats:
//   - quic://host:port?options  (QUIC transport)
//   - grpc://host:port?options  (gRPC transport)
//   - host:port?options         (QUIC transport, scheme-less)
//   - host:port                 (QUIC transport)
//   - host                      (QUIC transport, uses default port)
//
// IPv6 hosts are supported:
//   - quic://[::1]:3141
//   - grpc://[2001:db8::1]:50051
//
// Supported options:
//   - page_size: Results page size (default: 1000)
//   - hello_name: Client name (default: "geode-go")
//   - hello_ver: Client version (default: "0.1")
//   - conformance: GQL conformance level (default: "min")
//   - ca: Path to CA certificate
//   - cert: Path to client certificate (for mTLS)
//   - key: Path to client key (for mTLS)
//   - insecure_tls_skip_verify: Skip TLS verification (testing only, aliases: insecure, skip_verify)
//   - tls: Enable/disable TLS ("0" or "false" to disable, gRPC only)
//   - tenant: Tenant identifier sent in HELLO (alias: tenant_id)
//   - role: FLE role sent in HELLO for field-level access control
//   - totp_code: MFA TOTP code sent in HELLO
//   - recovery_code: single-use MFA recovery code sent in HELLO
//   - read_only: Refuse mutating statements (default: false, aliases: readonly, read-only)
//   - strict_tenancy: Refuse to connect without a concrete tenant (default: false)
//
// A repeated option key resolves to its LAST occurrence, so a DSN can be
// extended by appending overrides, e.g. base+"&tenant=override" always wins
// over an earlier "&tenant=base" in the same string (SONNY-806).
//
// Environment variables:
//   - GEODE_HOST: Default host if DSN is empty
//   - GEODE_PORT: Default port if not specified
//   - GEODE_TLS_CA: Default CA certificate path
func ParseDSN(dsn string) (*Config, error) {
	cfg := &Config{
		Transport:    TransportQUIC,
		Host:         constLocalhost,
		Port:         DefaultPort,
		PageSize:     DefaultPageSize,
		HelloName:    DefaultHelloName,
		HelloVersion: DefaultHelloVersion,
		Conformance:  DefaultConformance,

		MaxStreamsPerConn:   DefaultMaxStreamsPerConn,
		HealthProbeInterval: DefaultHealthProbeInterval,
	}

	// Apply environment variable defaults
	if host := os.Getenv("GEODE_HOST"); host != "" {
		cfg.Host = host
	}
	if port := os.Getenv("GEODE_PORT"); port != "" {
		cfg.Port = port
	}
	if ca := os.Getenv("GEODE_TLS_CA"); ca != "" {
		cfg.TLSCA = ca
	}

	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return cfg, nil
	}

	// Detect scheme
	switch {
	case strings.HasPrefix(dsn, "quic://"):
		cfg.Transport = TransportQUIC
		cfg.Port = DefaultPort
		return parseURLDSN(dsn, cfg)
	case strings.HasPrefix(dsn, "grpc://"):
		cfg.Transport = TransportGRPC
		cfg.Port = DefaultGRPCPort
		return parseURLDSN(dsn, cfg)
	default:
		// Check for unsupported schemes
		if idx := strings.Index(dsn, "://"); idx > 0 {
			scheme := dsn[:idx]
			return nil, &ConfigError{
				Field:   "scheme",
				Value:   scheme,
				Message: "unsupported scheme, use quic:// or grpc://",
			}
		}
		// Scheme-less - defaults to QUIC
		cfg.Transport = TransportQUIC
		cfg.Port = DefaultPort
		return parseSimpleDSN(dsn, cfg)
	}
}

// parseURLDSN parses a URL format DSN.
func parseURLDSN(dsn string, cfg *Config) (*Config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, &ConfigError{
			Field:   "dsn",
			Value:   redact.DSN(dsn),
			Message: "invalid URL format",
		}
	}

	if u.Host == "" {
		return nil, &ConfigError{
			Field:   constFieldHost,
			Message: constMsgHostRequired,
		}
	}

	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		// No port specified, use the host as-is with default port
		host = u.Host
		// port already set to default based on scheme
	} else {
		cfg.Port = port
	}

	if host == "" {
		return nil, &ConfigError{
			Field:   constFieldHost,
			Message: constMsgHostRequired,
		}
	}

	// Validate hostname for security (null bytes, length limits)
	if err := validate.Hostname(host); err != nil {
		return nil, &ConfigError{
			Field:   constFieldHost,
			Value:   host,
			Message: err.Error(),
		}
	}

	cfg.Host = host

	// Extract graph from URL path (e.g. quic://host:3141/mygraph)
	if u.Path != "" && u.Path != "/" {
		cfg.Graph = strings.TrimPrefix(u.Path, "/")
	}

	// Extract credentials from URL userinfo (user:pass@host)
	if u.User != nil {
		if username := u.User.Username(); username != "" {
			cfg.Username = username
		}
		if password, ok := u.User.Password(); ok {
			cfg.Password = password
		}
	}

	// Parse query parameters (may override userinfo credentials)
	if err := applyQueryParams(u.Query(), cfg); err != nil {
		return nil, err
	}

	return cfg, nil
}

// parseSimpleDSN parses a simple host:port?options format DSN.
func parseSimpleDSN(dsn string, cfg *Config) (*Config, error) {
	// Split off query string if present
	var queryStr string
	if idx := strings.Index(dsn, "?"); idx >= 0 {
		queryStr = dsn[idx+1:]
		dsn = dsn[:idx]
	}

	// Parse host:port (supports IPv6 in brackets)
	if dsn != "" {
		host, port, err := net.SplitHostPort(dsn)
		if err != nil {
			// No port specified, treat entire string as host
			host = dsn
			// port already set to default
		} else {
			cfg.Port = port
		}

		if host == "" {
			return nil, &ConfigError{
				Field:   constFieldHost,
				Message: constMsgHostRequired,
			}
		}

		// Validate hostname for security (null bytes, length limits)
		if err := validate.Hostname(host); err != nil {
			return nil, &ConfigError{
				Field:   constFieldHost,
				Value:   host,
				Message: err.Error(),
			}
		}

		cfg.Host = host
	}

	// Parse query parameters
	if queryStr != "" {
		params, err := url.ParseQuery(queryStr)
		if err != nil {
			return nil, &ConfigError{
				Field:   "options",
				Value:   strings.TrimPrefix(redact.DSN("?"+queryStr), "?"),
				Message: "invalid query parameters",
			}
		}
		if err := applyQueryParams(params, cfg); err != nil {
			return nil, err
		}
	}

	return cfg, nil
}

// applyQueryParams applies URL query parameters to the config.
//
//nolint:gocognit,gocyclo,cyclop,funlen // This is a straightforward switch statement for parsing DSN parameters.
func applyQueryParams(params url.Values, cfg *Config) error {
	for key, values := range params {
		if len(values) == 0 {
			continue
		}
		// A repeated key takes its LAST occurrence, so a DSN composed by
		// appending overrides ("base?...&tenant=a" + "&tenant=b" -> b) means
		// what it reads like. url.Values keeps occurrences in source order, so
		// the final element is the right-most one in the DSN text. Taking
		// values[0] instead would silently ignore every override appended to a
		// DSN that already carried the key — which is exactly how the
		// integration suite builds per-test DSNs from the shared one.
		val := values[len(values)-1]

		switch key {
		case constParamPageSize:
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				return &ConfigError{
					Field:   constParamPageSize,
					Value:   val,
					Message: constMsgMustBePositiveInteger,
				}
			}
			if n > MaxPageSize {
				return &ConfigError{
					Field:   constParamPageSize,
					Value:   val,
					Message: "exceeds maximum allowed value of " + strconv.Itoa(MaxPageSize),
				}
			}
			cfg.PageSize = n

		case "pool_size":
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				return &ConfigError{
					Field:   "pool_size",
					Value:   val,
					Message: constMsgMustBePositiveInteger,
				}
			}
			cfg.PoolSize = n

		case "max_streams":
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				return &ConfigError{
					Field:   "max_streams",
					Value:   val,
					Message: constMsgMustBePositiveInteger,
				}
			}
			cfg.MaxStreams = n

		case "max_streams_per_conn":
			// Unlike max_streams, non-positive values are not an error: they
			// clamp up to the minimum of 1. There must always be at least one
			// stream per connection or the pool cannot make progress.
			n, err := strconv.Atoi(val)
			if err != nil {
				return &ConfigError{
					Field:   "max_streams_per_conn",
					Value:   val,
					Message: "must be an integer",
				}
			}
			if n < 1 {
				n = 1
			}
			cfg.MaxStreamsPerConn = n

		case "health_probe_ms":
			// Milliseconds, not seconds: the whole point of the probe is to
			// catch an orphaned connection inside one operation's latency
			// budget, and the useful settings live well under a second.
			n, err := strconv.Atoi(val)
			if err != nil || n < 0 {
				return &ConfigError{
					Field:   "health_probe_ms",
					Value:   val,
					Message: "must be a non-negative integer (milliseconds; 0 disables)",
				}
			}
			cfg.HealthProbeInterval = time.Duration(n) * time.Millisecond

		case "hello_name":
			if val == "" {
				return &ConfigError{
					Field:   "hello_name",
					Message: "cannot be empty",
				}
			}
			cfg.HelloName = val

		case "hello_ver":
			if val == "" {
				return &ConfigError{
					Field:   "hello_ver",
					Message: "cannot be empty",
				}
			}
			cfg.HelloVersion = val

		case "conformance":
			cfg.Conformance = val

		case "ca":
			cfg.TLSCA = val

		case "cert":
			cfg.TLSCert = val

		case "key":
			cfg.TLSKey = val

		case "insecure_tls_skip_verify", "insecure", "skip_verify":
			cfg.InsecureSkipVerify = dsnTruthy(val)

		case "connect_timeout":
			n, err := strconv.Atoi(val)
			if err != nil || n < 0 {
				return &ConfigError{
					Field:   "connect_timeout",
					Value:   val,
					Message: "must be a non-negative integer (seconds)",
				}
			}
			cfg.ConnectTimeout = n

		case paramTLS:
			// tls=0 or tls=false disables TLS entirely (plaintext gRPC, for testing)
			if val == "0" || val == "false" {
				cfg.TLSDisabled = true
			}

		case "user", "username":
			cfg.Username = val

		case "pass", "password":
			cfg.Password = val

		case "graph":
			cfg.Graph = val

		case "tenant", "tenant_id":
			cfg.Tenant = val

		case "role":
			cfg.Role = val

		case paramTOTPCode:
			cfg.TOTPCode = val

		case paramRecoveryCode:
			cfg.RecoveryCode = val

		case "read_only", "readonly", "read-only":
			cfg.ReadOnly = dsnTruthy(val)

		case "strict_tenancy":
			cfg.StrictTenancy = dsnTruthy(val)

		default:
			// Ignore unknown parameters for forward compatibility
		}
	}

	// Validate mTLS configuration
	if (cfg.TLSCert != "" && cfg.TLSKey == "") || (cfg.TLSCert == "" && cfg.TLSKey != "") {
		return &ConfigError{
			Field:   paramTLS,
			Message: "both cert and key must be provided for mTLS",
		}
	}

	return nil
}

// Validate validates the configuration.
func (c *Config) Validate() error {
	if c.Host == "" {
		return &ConfigError{
			Field:   constFieldHost,
			Message: constMsgHostRequired,
		}
	}

	// Validate hostname for security (null bytes, length limits)
	if err := validate.Hostname(c.Host); err != nil {
		return &ConfigError{
			Field:   constFieldHost,
			Value:   c.Host,
			Message: err.Error(),
		}
	}

	if c.Port == "" {
		return &ConfigError{
			Field:   "port",
			Message: "port is required",
		}
	}

	// Validate port is numeric
	if _, err := strconv.Atoi(c.Port); err != nil {
		return &ConfigError{
			Field:   "port",
			Value:   c.Port,
			Message: "must be a valid port number",
		}
	}

	if c.PageSize <= 0 {
		return &ConfigError{
			Field:   constParamPageSize,
			Value:   strconv.Itoa(c.PageSize),
			Message: "must be positive",
		}
	}

	if c.PageSize > MaxPageSize {
		return &ConfigError{
			Field:   constParamPageSize,
			Value:   strconv.Itoa(c.PageSize),
			Message: "exceeds maximum allowed value of " + strconv.Itoa(MaxPageSize),
		}
	}

	// Validate transport type
	if c.Transport != TransportQUIC && c.Transport != TransportGRPC {
		return &ConfigError{
			Field:   "transport",
			Message: "unsupported transport type",
		}
	}

	// A HELLO carries one second factor. Which one the caller meant is not
	// guessable, and a recovery code spent by mistake is gone. No Value: both
	// fields are secrets.
	if c.RecoveryCode != "" && (c.TOTPCode != "" || c.TOTPProvider != nil) {
		return &ConfigError{
			Field:   paramRecoveryCode,
			Message: "cannot be combined with a TOTP code or TOTP provider",
		}
	}

	// A strict-tenancy engine rejects tenant-scoped operations from a session
	// whose resolved tenant is unset, empty, or the reserved "default"
	// sentinel (geode docs/security/MULTI_TENANT_HARDENING.md, GAP-0840).
	// Refuse at config time so the failure is a startup error rather than a
	// 42501 on the first tenant-scoped statement.
	if c.StrictTenancy && (c.Tenant == "" || c.Tenant == "default") {
		return ErrTenantRequired
	}

	return nil
}

// UnsupportedSchemeError is returned when an unsupported DSN scheme is used.
type UnsupportedSchemeError struct {
	Scheme string
}

func (e *UnsupportedSchemeError) Error() string {
	return "geode: unsupported scheme: " + e.Scheme
}
