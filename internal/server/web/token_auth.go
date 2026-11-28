//go:build linux

package web

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

// TokenAuthIDHeader carries the verified PBS API token identity to provisioning handlers.
const TokenAuthIDHeader = "X-PBS-Authenticated-Token"

// TokenUserHeader carries the PBS ticket userid to provisioning handlers authenticated by cookie.
const TokenUserHeader = "X-PBS-Authenticated-User"

const tokenVerifyTTL = time.Minute

// PBSAPIToken is a PBS API token credential: the token id before the colon and its secret.
type PBSAPIToken struct {
	AuthID string
	Secret string
}

// TokenVerifierUnavailable reports that PBS could not be reached to verify a token; callers fail closed with 503.
type TokenVerifierUnavailable struct{ Err error }

func (e *TokenVerifierUnavailable) Error() string {
	return "pbs token verification unavailable: " + e.Err.Error()
}

// verifyPBSAPIToken authenticates a token against PBS; tests replace it.
var verifyPBSAPIToken = verifyPBSAPITokenViaPBS

func verifyPBSAPITokenViaPBS(ctx context.Context, token PBSAPIToken) error {
	return verifyPBSAPITokenWith(ctx, pbsapi.NewLocal(), token)
}

func verifyPBSAPITokenWith(ctx context.Context, client *pbsapi.Client, token PBSAPIToken) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", pbsAPITokenHeader(token))
	var permissions any
	err = client.Get(ctx, request, "/access/permissions", nil, &permissions)
	var apiErr *pbsapi.Error
	if errors.As(err, &apiErr) && (apiErr.Status == http.StatusUnauthorized || apiErr.Status == http.StatusForbidden) {
		return fmt.Errorf("pbs rejected the token: %w", err)
	}
	if err != nil {
		return &TokenVerifierUnavailable{Err: err}
	}
	return nil
}

func pbsAPITokenHeader(token PBSAPIToken) string {
	return "PBSAPIToken=" + token.AuthID + ":" + token.Secret
}

// parsePBSAPIToken extracts a PBSAPIToken credential from the Authorization header.
func parsePBSAPIToken(r *http.Request) (PBSAPIToken, bool) {
	value, ok := strings.CutPrefix(r.Header.Get("Authorization"), "PBSAPIToken")
	if !ok || value == "" || value[0] != '=' && value[0] != ' ' && value[0] != '\t' {
		return PBSAPIToken{}, false
	}
	value = strings.TrimSpace(strings.TrimPrefix(value, "="))
	authID, secret, ok := strings.Cut(value, ":")
	if !ok || authID == "" || secret == "" || strings.ContainsAny(authID+secret, " \t\r\n") {
		return PBSAPIToken{}, false
	}
	return PBSAPIToken{AuthID: authID, Secret: secret}, true
}

var (
	tokenCacheMu sync.Mutex
	tokenCache   = map[string]time.Time{}
)

// checkPBSAPIToken verifies the presented token, caching accepted tokens for a minute so PBS is asked once per token per TTL.
func checkPBSAPIToken(ctx context.Context, r *http.Request) (PBSAPIToken, error) {
	token, ok := parsePBSAPIToken(r)
	if !ok {
		return PBSAPIToken{}, errors.New("no PBS API token presented")
	}
	sum := sha256.Sum256([]byte(token.AuthID + ":" + token.Secret))
	key := hex.EncodeToString(sum[:])
	now := time.Now()
	tokenCacheMu.Lock()
	if expiry, cached := tokenCache[key]; cached && now.Before(expiry) {
		tokenCacheMu.Unlock()
		return token, nil
	}
	for k, expiry := range tokenCache {
		if !now.Before(expiry) {
			delete(tokenCache, k)
		}
	}
	tokenCacheMu.Unlock()
	if err := verifyPBSAPIToken(ctx, token); err != nil {
		return PBSAPIToken{}, err
	}
	tokenCacheMu.Lock()
	tokenCache[key] = now.Add(tokenVerifyTTL)
	tokenCacheMu.Unlock()
	return token, nil
}

// ticketUser returns the userid embedded in a valid PBS ticket cookie, or "".
func ticketUser(r *http.Request) string {
	cookie, err := r.Cookie("__Host-PBSAuthCookie")
	if err != nil {
		cookie, err = r.Cookie("PBSAuthCookie")
		if err != nil {
			return ""
		}
	}
	left, _, _, err := splitPBS(cookie.Value)
	if err != nil {
		return ""
	}
	user, _, _ := strings.Cut(left, ":")
	return user
}

// ProvisionerOnly admits a verified PBS API token (TokenAuthIDHeader) or any ServerOnly caller (TokenUserHeader).
func ProvisionerOnly(app *application.Runtime, next http.Handler) http.HandlerFunc {
	return CORS(app, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(TokenAuthIDHeader)
		r.Header.Del(TokenUserHeader)
		if _, presented := parsePBSAPIToken(r); presented {
			token, err := checkPBSAPIToken(r.Context(), r)
			if err != nil {
				if _, ok := errors.AsType[*TokenVerifierUnavailable](err); ok {
					log.Error(err, "", "hostname", getClientInfo(r), "mode", "provisioner_only")
					respond.Error(w, http.StatusServiceUnavailable, errors.New("token verification is unavailable"))
					return
				}
				log.Error(err, "", "hostname", getClientInfo(r), "mode", "provisioner_only")
				respond.Error(w, http.StatusUnauthorized, errors.New("authentication failed - no authentication credentials provided"))
				return
			}
			r.Header.Set(TokenAuthIDHeader, token.AuthID)
			next.ServeHTTP(w, r)
			return
		}
		if err := checkProxyAuth(r); err != nil && !IsLocalhost(r) {
			log.Error(err, "", "hostname", getClientInfo(r), "mode", "provisioner_only")
			respond.Error(w, http.StatusUnauthorized, errors.New("authentication failed - no authentication credentials provided"))
			return
		}
		if user := ticketUser(r); user != "" {
			r.Header.Set(TokenUserHeader, user)
		}
		next.ServeHTTP(w, r)
	}))
}

// SetPBSAPITokenVerifier replaces the token verifier and returns a function restoring the PBS-backed default.
func SetPBSAPITokenVerifier(verify func(ctx context.Context, token PBSAPIToken) error) func() {
	previous := verifyPBSAPIToken
	verifyPBSAPIToken = verify
	tokenCacheMu.Lock()
	tokenCache = map[string]time.Time{}
	tokenCacheMu.Unlock()
	return func() {
		verifyPBSAPIToken = previous
		tokenCacheMu.Lock()
		tokenCache = map[string]time.Time{}
		tokenCacheMu.Unlock()
	}
}
