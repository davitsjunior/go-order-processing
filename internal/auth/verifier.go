// Package auth identifica o usuário a partir do token emitido pelo Keycloak.
package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

// ErrInvalidToken indica um token que não deve ser aceito. Qualquer outro erro é uma
// falha ao verificá-lo, da qual o cliente não tem culpa.
var ErrInvalidToken = errors.New("invalid token")

// O cliente HTTP padrão não tem prazo: um servidor de chaves congelado prenderia a busca
// para sempre, e com ela todas as requisições que dependem de uma chave nova.
const jwksTimeout = 3 * time.Second

// Config diz quais tokens aceitar.
type Config struct {
	// IssuerURL é comparada com o campo iss, e nunca acessada: dentro do Docker, o
	// endereço público do Keycloak não funciona.
	IssuerURL string
	// JWKSURL é de onde as chaves públicas são lidas.
	JWKSURL string
	// Audience é o nome desta API no campo aud. Impede o uso de tokens de outras APIs.
	Audience string
}

// Verifier valida tokens localmente. As chaves públicas ficam em memória e são buscadas
// de novo quando aparece uma assinatura que elas não reconhecem.
type Verifier struct {
	issuer string
	config *oidc.Config
	keys   *oidc.RemoteKeySet
}

// NewVerifier cria um Verifier sem acessar a rede.
func NewVerifier(cfg Config) *Verifier {
	ctx := oidc.ClientContext(context.Background(), &http.Client{Timeout: jwksTimeout})
	return &Verifier{
		issuer: cfg.IssuerURL,
		keys:   oidc.NewRemoteKeySet(ctx, cfg.JWKSURL),
		config: &oidc.Config{
			ClientID: cfg.Audience, // a biblioteca compara ClientID com o campo aud
			// Lista fixa: o algoritmo informado no token não é confiável.
			SupportedSigningAlgs: []string{oidc.RS256},
		},
	}
}

// Verify confere assinatura, iss, aud e exp, e retorna o identificador do usuário (sub).
func (v *Verifier) Verify(ctx context.Context, token string) (string, error) {
	keys := &observedKeySet{keys: v.keys}
	verified, err := oidc.NewVerifier(v.issuer, keys, v.config).Verify(ctx, token)
	if keys.fetchErr != nil {
		return "", fmt.Errorf("fetch signing keys: %w", keys.fetchErr)
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	if verified.Subject == "" {
		return "", fmt.Errorf("%w: missing sub", ErrInvalidToken)
	}
	return verified.Subject, nil
}

// observedKeySet guarda a falha ao buscar as chaves, que a biblioteca converte em texto e
// mistura com a de assinatura inválida. É criado a cada verificação.
type observedKeySet struct {
	keys     oidc.KeySet
	fetchErr error
}

func (k *observedKeySet) VerifySignature(ctx context.Context, jwt string) ([]byte, error) {
	payload, err := k.keys.VerifySignature(ctx, jwt)
	// Só a falha de busca embrulha outro erro; a de assinatura inválida, não.
	k.fetchErr = errors.Unwrap(err)
	return payload, err
}
