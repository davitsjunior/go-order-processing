// Package authtest emite tokens para os testes, no lugar do Keycloak.
package authtest

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/auth"
)

// Audience é o nome da API nos tokens de Issuer.
const Audience = "orders-api"

// Issuer assina tokens e publica a chave pública correspondente.
type Issuer struct {
	key    *rsa.PrivateKey
	keyID  string
	server *httptest.Server
	// Requests conta as buscas de chaves recebidas.
	Requests atomic.Int32
	down     atomic.Bool
}

// NewIssuer inicia um Issuer, encerrado ao fim do teste.
func NewIssuer(t *testing.T) *Issuer {
	t.Helper()
	i := &Issuer{}
	i.RotateKey(t)
	i.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		i.Requests.Add(1)
		if i.down.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{
			"kty": "RSA", "alg": "RS256", "use": "sig", "kid": i.keyID,
			"n": encode(i.key.N.Bytes()),
			"e": encode(big.NewInt(int64(i.key.E)).Bytes()),
		}}})
	}))
	t.Cleanup(i.server.Close)
	return i
}

// Config retorna a configuração que aceita os tokens deste Issuer.
func (i *Issuer) Config() auth.Config {
	return auth.Config{IssuerURL: "http://issuer.test", JWKSURL: i.server.URL, Audience: Audience}
}

// RotateKey troca a chave de assinatura. Não pode ser chamada durante uma busca.
func (i *Issuer) RotateKey(t *testing.T) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	i.key, i.keyID = key, rand.Text()
}

// SetDown faz a busca de chaves falhar.
func (i *Issuer) SetDown(down bool) {
	i.down.Store(down)
}

// PublicKey retorna a chave pública atual.
func (i *Issuer) PublicKey() *rsa.PublicKey {
	return &i.key.PublicKey
}

// Token emite um token válido para subject. As alterações substituem campos do conteúdo;
// um valor nil remove o campo.
func (i *Issuer) Token(t *testing.T, subject string, changes map[string]any) string {
	t.Helper()
	claims := map[string]any{
		"iss": "http://issuer.test", "aud": Audience, "sub": subject,
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Minute).Unix(),
	}
	maps.Copy(claims, changes)
	maps.DeleteFunc(claims, func(_ string, v any) bool { return v == nil })

	input := Unsigned(t, map[string]any{"alg": "RS256", "kid": i.keyID}, claims)
	hash := sha256.Sum256([]byte(input))
	signature, err := rsa.SignPKCS1v15(nil, i.key, crypto.SHA256, hash[:])
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return input + "." + encode(signature)
}

// Unsigned monta as duas primeiras partes de um token.
func Unsigned(t *testing.T, header, claims map[string]any) string {
	t.Helper()
	h, err := json.Marshal(header)
	if err != nil {
		t.Fatalf("encode header: %v", err)
	}
	c, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("encode claims: %v", err)
	}
	return encode(h) + "." + encode(c)
}

func encode(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}
