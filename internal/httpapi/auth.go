package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/auth"
)

// Só há espera quando a chave do token ainda não está em memória.
const authTimeout = 2 * time.Second

// TokenVerifier valida um token e retorna o identificador do usuário. Em produção, é o
// auth.Verifier. Um token recusado resulta em auth.ErrInvalidToken.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (userID string, err error)
}

// userHandler atende a uma requisição de um usuário já identificado. Receber userID como
// parâmetro impede registrar, por engano, uma rota dessas sem autenticação.
type userHandler func(w http.ResponseWriter, r *http.Request, userID string)

func requireUser(tokens TokenVerifier, next userHandler, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := bearerToken(r)
		if !ok {
			writeUnauthorized(w, r, logger, "Bearer")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), authTimeout)
		defer cancel()
		userID, err := tokens.Verify(ctx, token)
		if errors.Is(err, auth.ErrInvalidToken) {
			// O motivo fica só no log, para não orientar quem tenta forjar um token.
			logger.InfoContext(r.Context(), "token rejected", "error", err)
			writeUnauthorized(w, r, logger, `Bearer error="invalid_token"`)
			return
		}
		if err != nil {
			logger.ErrorContext(r.Context(), "verify token", "error", err)
			writeUnavailable(w, r, logger)
			return
		}
		next(w, r, userID)
	}
}

// bearerToken lê o cabeçalho "Authorization: Bearer <token>". O nome do esquema não
// diferencia maiúsculas (RFC 9110).
func bearerToken(r *http.Request) (string, bool) {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	token = strings.TrimSpace(token)
	return token, strings.EqualFold(scheme, "Bearer") && token != ""
}

func writeUnauthorized(w http.ResponseWriter, r *http.Request, logger *slog.Logger, challenge string) {
	w.Header().Set("WWW-Authenticate", challenge)
	writeError(w, r, logger, http.StatusUnauthorized,
		errorDetail{Code: "unauthorized", Message: "a valid bearer token is required"})
}
