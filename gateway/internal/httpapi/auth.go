package httpapi

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/Taufik041/langgenie/gateway/internal/accounts"
	"github.com/Taufik041/langgenie/gateway/internal/keys"
)

func bearer(r *http.Request) string {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

// withKey lets a request through with an active API key.
func (s *Server) withKey(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		secret := r.Header.Get("api-subscription-key")
		if secret == "" {
			secret = bearer(r)
		}
		keyID, workspaceID, err := keys.Verify(r.Context(), s.Pool, secret)
		if errors.Is(err, keys.ErrNotFound) {
			fail(w, http.StatusUnauthorized, "invalid_api_key",
				"Missing or invalid API key. Pass it in the `api-subscription-key` header.")
			return
		}
		if err != nil {
			unavailable(w, r, err)
			return
		}
		next(w, withCaller(r, caller{workspaceID: workspaceID, keyID: &keyID}))
	}
}

// internal lets a request through from the web server, which holds INTERNAL_TOKEN.
func (s *Server) internal(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(bearer(r)), []byte(s.InternalToken)) != 1 || s.InternalToken == "" {
			fail(w, http.StatusUnauthorized, "unauthorized", "Not allowed.")
			return
		}
		next(w, r)
	}
}

// withSession also needs a signed-in user, whose session token the web server passes on.
func (s *Server) withSession(next http.HandlerFunc) http.HandlerFunc {
	return s.internal(func(w http.ResponseWriter, r *http.Request) {
		user, err := accounts.BySession(r.Context(), s.Pool, r.Header.Get(sessionHeader))
		if errors.Is(err, accounts.ErrNoSession) {
			fail(w, http.StatusUnauthorized, "no_session", "Please log in.")
			return
		}
		if err != nil {
			unavailable(w, r, err)
			return
		}
		next(w, withCaller(r, caller{workspaceID: user.WorkspaceID}))
	})
}

const sessionHeader = "X-Session-Token"
