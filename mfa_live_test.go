package geode

// Live MFA login tests. They need a server with MFA login support and an
// enrolled user, so they skip unless GEODE_MFA_TEST_DSNS is set:
//
//	GEODE_MFA_TEST_DSNS      space-separated DSNs without credentials or second
//	                         factor, each with at least one query parameter
//	GEODE_MFA_TEST_USER      user with MFA enabled
//	GEODE_MFA_TEST_PASSWORD  its password
//	GEODE_MFA_TEST_SECRET    its base32 TOTP secret
//	GEODE_MFA_TEST_RECOVERY  unused recovery codes, comma-separated, one per DSN
//	GEODE_MFA_TEST_PLAIN_USER, GEODE_MFA_TEST_PLAIN_PASSWORD  user without MFA

import (
	"context"
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // RFC 6238 TOTP is HMAC-SHA1
	"database/sql"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func liveTOTP(t *testing.T, secret string) string {
	t.Helper()
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.TrimRight(strings.ToUpper(secret), "="))
	if err != nil {
		t.Fatalf("bad TOTP secret: %v", err)
	}
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(time.Now().Unix()/30)) //nolint:gosec // positive
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	off := sum[len(sum)-1] & 0x0f
	return fmt.Sprintf("%06d", (binary.BigEndian.Uint32(sum[off:])&0x7fffffff)%1_000_000)
}

// wrongTOTP returns a code outside the accepted window.
func wrongTOTP(t *testing.T, secret string) string {
	t.Helper()
	var n int
	_, _ = fmt.Sscanf(liveTOTP(t, secret), "%d", &n)
	return fmt.Sprintf("%06d", (n+500_000)%1_000_000)
}

func liveQuery(ctx context.Context, db *sql.DB) error {
	var x int64
	if err := db.QueryRowContext(ctx, "RETURN 1 AS x").Scan(&x); err != nil {
		return err
	}
	if x != 1 {
		return fmt.Errorf("RETURN 1 gave %d", x)
	}
	return nil
}

func TestLiveMFA(t *testing.T) { //nolint:gocognit // one live scenario per transport, read in order
	dsns := strings.Fields(os.Getenv("GEODE_MFA_TEST_DSNS"))
	if len(dsns) == 0 {
		t.Skip("GEODE_MFA_TEST_DSNS is not set")
	}
	user := url.QueryEscape(os.Getenv("GEODE_MFA_TEST_USER"))
	pass := url.QueryEscape(os.Getenv("GEODE_MFA_TEST_PASSWORD"))
	secret := os.Getenv("GEODE_MFA_TEST_SECRET")
	recovery := strings.Split(os.Getenv("GEODE_MFA_TEST_RECOVERY"), ",")
	if len(recovery) < len(dsns) {
		t.Fatalf("need %d recovery codes", len(dsns))
	}

	for i, base := range dsns {
		name, _, _ := strings.Cut(base, ":")
		dsn := base + "&user=" + user + "&pass=" + pass

		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			open := func(extra string) *sql.DB {
				db, err := sql.Open("geode", dsn+extra)
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				t.Cleanup(func() { _ = db.Close() })
				return db
			}
			refused := func(what string, err error) {
				t.Helper()
				if !errors.Is(err, ErrMFARequiredOrFailed) {
					t.Fatalf("%s: want ErrMFARequiredOrFailed, got %v", what, err)
				}
				var de *DriverError
				if !errors.As(err, &de) || de.Code != "AUTH" {
					t.Fatalf("%s: want an AUTH DriverError, got %v", what, err)
				}
				t.Logf("%s: %v", what, err)
			}
			works := func(what string, db *sql.DB) {
				t.Helper()
				if err := liveQuery(ctx, db); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				t.Logf("%s: query ok", what)
			}

			refused("no code", liveQuery(ctx, open("")))
			refused("wrong code", liveQuery(ctx, open("&totp_code="+wrongTOTP(t, secret))))
			works("TOTP code", open("&totp_code="+liveTOTP(t, secret)))

			once := open("&recovery_code=" + url.QueryEscape(recovery[i]))
			once.SetMaxOpenConns(1)
			works("recovery code, first use", once)
			works("recovery code, same connection again", once)
			refused("recovery code, second use", liveQuery(ctx, open("&recovery_code="+url.QueryEscape(recovery[i]))))

			plain := base + "&user=" + url.QueryEscape(os.Getenv("GEODE_MFA_TEST_PLAIN_USER")) +
				"&pass=" + url.QueryEscape(os.Getenv("GEODE_MFA_TEST_PLAIN_PASSWORD"))
			pdb, err := sql.Open("geode", plain)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = pdb.Close() })
			works("user without MFA, no code", pdb)

			cfg, err := ParseDSN(dsn)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int64
			var bad atomic.Bool
			cfg.TOTPProvider = func(context.Context) (string, error) {
				calls.Add(1)
				if bad.Load() {
					return wrongTOTP(t, secret), nil
				}
				return liveTOTP(t, secret), nil
			}
			connector, err := NewConnector(cfg)
			if err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(connector)
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxIdleConns(0) // every use is a new connection
			works("provider", db)
			first := calls.Load()
			works("provider, new connection", db)
			if calls.Load() <= first {
				t.Fatalf("provider not asked again: %d then %d", first, calls.Load())
			}

			// Concurrent connections, then a refused one beside them.
			held := make([]*sql.Conn, 4)
			errs := make(chan error, len(held))
			for j := range held {
				go func(j int) {
					var cerr error
					held[j], cerr = db.Conn(ctx)
					errs <- cerr
				}(j)
			}
			for range held {
				if err := <-errs; err != nil {
					t.Fatalf("concurrent connect: %v", err)
				}
			}
			bad.Store(true)
			_, err = db.Conn(ctx)
			refused("refused connection beside live ones", err)
			bad.Store(false)
			for _, c := range held {
				var x int64
				if err := c.QueryRowContext(ctx, "RETURN 1 AS x").Scan(&x); err != nil {
					t.Fatalf("sibling connection after a refusal: %v", err)
				}
				_ = c.Close()
			}
			works("provider after a refusal", db)
			if connector.quicPool != nil {
				connector.quicPool.mu.Lock()
				n := len(connector.quicPool.conns)
				connector.quicPool.mu.Unlock()
				if n != 1 {
					t.Errorf("pooled QUIC connections = %d, want 1", n)
				}
			}

			pool, err := NewPoolFromConfig(cfg)
			if err != nil {
				t.Fatalf("NewPoolFromConfig: %v", err)
			}
			t.Cleanup(func() { _ = pool.Close() })
			works("Pool with provider", pool.DB())
		})
	}
}
