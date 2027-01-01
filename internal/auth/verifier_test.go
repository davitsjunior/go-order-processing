package auth_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/auth"
	"github.com/davitsjunior/go-order-processing/internal/authtest"
)

func TestVerifyAcceptsValidToken(t *testing.T) {
	issuer := authtest.NewIssuer(t)
	v := auth.NewVerifier(issuer.Config())
	// O Keycloak envia aud como texto ou lista.
	for _, aud := range []any{authtest.Audience, []string{"account", authtest.Audience}} {
		got, err := v.Verify(t.Context(), issuer.Token(t, "user-1", map[string]any{"aud": aud}))
		if err != nil || got != "user-1" {
			t.Errorf("Verify() with aud %v = %q, %v; want user-1", aud, got, err)
		}
	}
	if n := issuer.Requests.Load(); n != 1 {
		t.Errorf("keys fetched %d times, want 1", n)
	}
}

func TestVerifyRejectsInvalidTokens(t *testing.T) {
	issuer, other := authtest.NewIssuer(t), authtest.NewIssuer(t)
	valid := issuer.Token(t, "user-1", nil)
	parts := strings.Split(valid, ".")
	claims := map[string]any{
		"iss": issuer.Config().IssuerURL, "aud": authtest.Audience, "sub": "user-1", "exp": time.Now().Add(time.Hour).Unix(),
	}
	change := func(field string, value any) string {
		return issuer.Token(t, "user-1", map[string]any{field: value})
	}

	tests := map[string]string{
		"empty":                 "",
		"not a token":           "abc",
		"signed by another key": other.Token(t, "user-1", nil),
		"changed content":       parts[0] + "." + strings.Split(issuer.Token(t, "admin", nil), ".")[1] + "." + parts[2],
		"without signature":     parts[0] + "." + parts[1] + ".",
		"algorithm none":        authtest.Unsigned(t, map[string]any{"alg": "none"}, claims) + ".",
		"public key as secret":  signWithPublicKey(t, issuer, claims),
		"expired":               change("exp", time.Now().Add(-time.Second).Unix()),
		"without expiration":    change("exp", nil),
		"another issuer":        change("iss", "http://other.test"),
		"another audience":      change("aud", "account"),
		"without audience":      change("aud", nil),
		"without subject":       change("sub", nil),
		"not valid yet":         change("nbf", time.Now().Add(time.Hour).Unix()),
	}
	v := auth.NewVerifier(issuer.Config())
	for name, token := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := v.Verify(t.Context(), token)
			if !errors.Is(err, auth.ErrInvalidToken) || got != "" {
				t.Errorf("Verify() = %q, %v; want %v", got, err, auth.ErrInvalidToken)
			}
		})
	}
}

// Ataque clássico: usar a chave pública, que todos conhecem, como segredo de um algoritmo
// simétrico.
func signWithPublicKey(t *testing.T, issuer *authtest.Issuer, claims map[string]any) string {
	t.Helper()
	secret, err := x509.MarshalPKIXPublicKey(issuer.PublicKey())
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}
	input := authtest.Unsigned(t, map[string]any{"alg": "HS256"}, claims)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestVerifyFindsRotatedKey(t *testing.T) {
	issuer := authtest.NewIssuer(t)
	v := auth.NewVerifier(issuer.Config())
	if _, err := v.Verify(t.Context(), issuer.Token(t, "u", nil)); err != nil {
		t.Fatalf("Verify() before rotation: %v", err)
	}
	issuer.RotateKey(t)
	if _, err := v.Verify(t.Context(), issuer.Token(t, "u", nil)); err != nil {
		t.Errorf("Verify() after rotation: %v", err)
	}
}

func TestVerifyWhenKeysAreUnavailable(t *testing.T) {
	issuer := authtest.NewIssuer(t)
	v := auth.NewVerifier(issuer.Config())
	token := issuer.Token(t, "u", nil)

	issuer.SetDown(true)
	if _, err := v.Verify(t.Context(), token); err == nil || errors.Is(err, auth.ErrInvalidToken) {
		t.Errorf("Verify() without keys = %v, want a failure that does not blame the token", err)
	}

	issuer.SetDown(false)
	if _, err := v.Verify(t.Context(), token); err != nil {
		t.Fatalf("Verify() after recovery: %v", err)
	}
	issuer.SetDown(true)
	if _, err := v.Verify(t.Context(), token); err != nil {
		t.Errorf("Verify() with keys in memory = %v, want nil", err)
	}
}

// Aceita conexões e nunca responde. A busca precisa terminar sozinha: a seguinte espera
// por ela, mesmo que a requisição que a iniciou já tenha desistido.
func TestVerifyRecoversFromFrozenKeyServer(t *testing.T) {
	t.Parallel()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	issuer := authtest.NewIssuer(t)
	cfg := issuer.Config()
	cfg.JWKSURL = "http://" + ln.Addr().String()

	started := time.Now()
	_, err = auth.NewVerifier(cfg).Verify(t.Context(), issuer.Token(t, "u", nil))
	if err == nil || errors.Is(err, auth.ErrInvalidToken) || time.Since(started) > 5*time.Second {
		t.Errorf("Verify() = %v after %s, want a timely failure", err, time.Since(started))
	}
}
