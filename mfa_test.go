package geode

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"geodedb.com/geode/proto"
	"google.golang.org/protobuf/encoding/protowire"
	gpb "google.golang.org/protobuf/proto"
)

func mfaTestConfig() *Config {
	return &Config{
		Host: constLocalhost, Port: DefaultPort, PageSize: DefaultPageSize,
		Username: "u", Password: "p",
		HelloName: "n", HelloVersion: "v", Conformance: "min",
	}
}

// sentHello runs sendHello against a mock and returns the message it sent.
func sentHello(t *testing.T, cfg *Config) *proto.QuicClientMessage {
	t.Helper()
	m := newMockTransport()
	m.push(&proto.QuicServerMessage{Msg: &proto.QuicServerMessage_Hello{
		Hello: &proto.HelloResponse{Success: true},
	}})
	if _, err := sendHello(context.Background(), cfg, m); err != nil {
		t.Fatalf("sendHello: %v", err)
	}
	return m.sent[0]
}

func TestHello_SecondFactorAbsentIsByteIdentical(t *testing.T) {
	var hello []byte
	for _, f := range []struct {
		num protowire.Number
		val string
	}{{1, "u"}, {2, "p"}, {4, "n"}, {5, "v"}, {6, "min"}} {
		hello = protowire.AppendTag(hello, f.num, protowire.BytesType)
		hello = protowire.AppendString(hello, f.val)
	}
	want := protowire.AppendTag(nil, 1, protowire.BytesType)
	want = protowire.AppendBytes(want, hello)

	got, err := sentHello(t, mfaTestConfig()).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("HELLO without a second factor changed:\n got %x\nwant %x", got, want)
	}
}

func TestHello_SecondFactorFields(t *testing.T) {
	provider := func(context.Context) (string, error) { return "654321", nil }
	empty := func(context.Context) (string, error) { return "", nil }

	for _, tc := range []struct {
		name           string
		set            func(*Config)
		totp, recovery string
	}{
		{"static", func(c *Config) { c.TOTPCode = "123456" }, "123456", ""},
		{"recovery", func(c *Config) { c.RecoveryCode = "abcd-efgh" }, "", "abcd-efgh"},
		{"provider", func(c *Config) { c.TOTPProvider = provider }, "654321", ""},
		{"provider beats static", func(c *Config) { c.TOTPCode, c.TOTPProvider = "123456", provider }, "654321", ""},
		{"empty provider code", func(c *Config) { c.TOTPProvider = empty }, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := mfaTestConfig()
			tc.set(cfg)
			wire, err := sentHello(t, cfg).Encode()
			if err != nil {
				t.Fatal(err)
			}
			var msg proto.QuicClientMessage
			if err := gpb.Unmarshal(wire, &msg); err != nil {
				t.Fatal(err)
			}
			req := msg.GetHello()
			if req.GetTotpCode() != tc.totp || (req.TotpCode != nil) != (tc.totp != "") {
				t.Errorf("totp_code = %v, want %q", req.TotpCode, tc.totp)
			}
			if req.GetRecoveryCode() != tc.recovery || (req.RecoveryCode != nil) != (tc.recovery != "") {
				t.Errorf("recovery_code = %v, want %q", req.RecoveryCode, tc.recovery)
			}
		})
	}
}

func TestHello_ProviderCalledEveryTime(t *testing.T) {
	calls := 0
	cfg := mfaTestConfig()
	cfg.TOTPProvider = func(context.Context) (string, error) { calls++; return "123456", nil }
	sentHello(t, cfg)
	sentHello(t, cfg)
	if calls != 2 {
		t.Errorf("provider calls = %d, want 2", calls)
	}
}

func TestHello_ProviderErrorSendsNothing(t *testing.T) {
	boom := errors.New("no authenticator")
	cfg := mfaTestConfig()
	cfg.TOTPProvider = func(context.Context) (string, error) { return "", boom }
	m := newMockTransport()
	_, err := sendHello(context.Background(), cfg, m)
	if !errors.Is(err, boom) || !isSecondFactorFailure(err) {
		t.Errorf("err = %v", err)
	}
	if len(m.sent) != 0 {
		t.Error("HELLO was sent without the code")
	}
}

func TestHello_MFARefusalIsTyped(t *testing.T) {
	for msg, want := range map[string]bool{
		mfaRefusalMessage:       true,
		"Authentication failed": false,
	} {
		m := newMockTransport()
		m.push(&proto.QuicServerMessage{Msg: &proto.QuicServerMessage_Hello{
			Hello: &proto.HelloResponse{ErrorMessage: msg},
		}})
		_, err := sendHello(context.Background(), mfaTestConfig(), m)
		if got := errors.Is(err, ErrMFARequiredOrFailed); got != want {
			t.Errorf("%q: errors.Is(ErrMFARequiredOrFailed) = %v, want %v", msg, got, want)
		}
		var de *DriverError
		if !errors.As(err, &de) || de.Code != "AUTH" {
			t.Errorf("%q: want a DriverError with code AUTH, got %v", msg, err)
		}
		if Classify(err) != RetryNever {
			t.Errorf("%q: Classify = %v, want RetryNever", msg, Classify(err))
		}
	}
}

func TestParseDSN_SecondFactor(t *testing.T) {
	for _, dsn := range []string{
		"quic://u:p@h:3141?totp_code=123456",
		"grpc://u:p@h:50051?totp_code=123456",
		"h:3141?totp_code=123456",
	} {
		cfg, err := ParseDSN(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.TOTPCode != "123456" || cfg.RecoveryCode != "" {
			t.Errorf("%s: parsed %q / %q", dsn, cfg.TOTPCode, cfg.RecoveryCode)
		}
		again, err := ParseDSN(cfg.FormatDSN())
		if err != nil || again.TOTPCode != cfg.TOTPCode {
			t.Errorf("%s: round trip lost the code: %v", dsn, err)
		}
	}

	cfg, err := ParseDSN("h:3141?recovery_code=abcd-efgh")
	if err != nil {
		t.Fatal(err)
	}
	again, err := ParseDSN(cfg.FormatDSN())
	if err != nil || cfg.RecoveryCode != "abcd-efgh" || again.RecoveryCode != "abcd-efgh" {
		t.Errorf("recovery_code parse or round trip failed: %v", err)
	}
}

func TestSecondFactor_Conflicts(t *testing.T) {
	for name, set := range map[string]func(*Config){
		"static": func(c *Config) { c.TOTPCode = "123456" },
		"provider": func(c *Config) {
			c.TOTPProvider = func(context.Context) (string, error) {
				t.Error("provider called for a refused config")
				return "", nil
			}
		},
	} {
		cfg := mfaTestConfig()
		cfg.RecoveryCode = "abcd-efgh"
		set(cfg)
		_, err := NewConnector(cfg)
		var ce *ConfigError
		if !errors.As(err, &ce) {
			t.Fatalf("%s: want ConfigError, got %v", name, err)
		}
		if strings.Contains(err.Error(), "abcd") || strings.Contains(err.Error(), "123456") {
			t.Errorf("%s: error leaks a code: %v", name, err)
		}
	}
}

func TestSecondFactor_RecoveryCodeSkipsQUICPool(t *testing.T) {
	for dsn, pooled := range map[string]bool{
		"h:3141":                         true,
		"h:3141?totp_code=123456":        true,
		"h:3141?recovery_code=abcd-efgh": false,
	} {
		c, err := registeredDriver.OpenConnector(dsn)
		if err != nil {
			t.Fatal(err)
		}
		conn := c.(*Connector)
		if got := conn.quicPool != nil; got != pooled {
			t.Errorf("%s: pooled = %v, want %v", dsn, got, pooled)
		}
		_ = conn.Close()
	}
}

func TestSecondFactor_NeverShownByRedactionOrParseErrors(t *testing.T) {
	for _, dsn := range []string{
		"quic://u:p@h:3141?totp_code=123456&recovery_code=abcd-efgh",
		"h:3141?TOTP_CODE=123456&Recovery_Code=abcd-efgh",
		"h:3141?totp%5Fcode=123456&recovery%5fcode=abcd-efgh",
	} {
		got := RedactDSN(dsn)
		if strings.Contains(got, "123456") || strings.Contains(got, "abcd") {
			t.Errorf("RedactDSN(%q) = %q", dsn, got)
		}
	}

	for _, dsn := range []string{
		"quic://u:p@h:bad port?totp_code=123456&recovery_code=abcd-efgh",
		"h:3141?totp_code=123456&recovery_code=abcd-efgh&x=%zz",
	} {
		_, err := ParseDSN(dsn)
		if err == nil {
			t.Fatalf("ParseDSN(%q) unexpectedly succeeded", dsn)
		}
		if strings.Contains(err.Error(), "123456") || strings.Contains(err.Error(), "abcd") {
			t.Errorf("parse error leaks a code: %v", err)
		}
	}
}
