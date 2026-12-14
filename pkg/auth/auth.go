package auth

import (
	"bifract/pkg/api"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"path/filepath"

	"bifract/internal/setup"
	"bifract/pkg/clientip"
	"bifract/pkg/fractals"
	"bifract/pkg/ingest"
	"bifract/pkg/rbac"
	"bifract/pkg/settings"
	"bifract/pkg/storage"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

const (
	bcryptCost        = 12
	inviteTokenBytes  = 32 // 64 hex chars
	inviteExpiry      = 7 * 24 * time.Hour
	minPasswordLength = setup.MinPasswordLength

	// Login rate limiting. Failures are counted per account and per client
	// address, each in a window from its first failure.
	//
	// The account limit is what stops guessing one password: it holds however
	// many addresses the guesses come from. Anyone who knows a username can
	// trigger it, so it does not apply at addresses the account recently signed
	// in from (knownAddresses); its owner is not locked out.
	//
	// The address limit catches one client spraying many accounts. It is set
	// higher because an office or VPN puts many people behind one address.
	//
	// loginMaxFailures and loginBlockDuration also govern wrong MFA codes per
	// user (mfaLimiter).
	loginMaxFailures          = 5 // per account, and per user for MFA codes
	loginBlockDuration        = 15 * time.Minute
	loginAccountBlockDuration = 5 * time.Minute
	loginIPMaxFailures        = 20
	// loginUnknownBuckets is how many buckets usernames that do not exist are
	// counted in, which bounds the memory they can take.
	loginUnknownBuckets = 1 << 16
	loginWindowDuration = 15 * time.Minute

	knownAddressTTL     = 30 * 24 * time.Hour
	knownAddressPerUser = 8

	// Default admin password used in init-postgres.sql (hashed without pepper)
	defaultAdminPassword = "bifract"
)

var errSessionNotFound = fmt.Errorf("session not found")

// loginAttempt tracks failed attempts for one key: an address, or a username.
type loginAttempt struct {
	failures     int
	firstFailure time.Time
	blockedUntil time.Time
	inFlight     int // tries begun and not yet ended
}

// loginRateLimiter blocks a key (an address or a username) after too many
// failures in a window.
type loginRateLimiter struct {
	mu            sync.Mutex
	attempts      map[string]*loginAttempt
	maxFailures   int
	blockDuration time.Duration
}

// unknownUserSeed keys the bucket hash, so names cannot be picked to share one.
var unknownUserSeed = maphash.MakeSeed()

// unknownUserKey buckets unknown usernames so every one is limited like a real account, in bounded memory.
func unknownUserKey(username string) string {
	return strconv.FormatUint(maphash.String(unknownUserSeed, username)%loginUnknownBuckets, 10)
}

// newLoginRateLimiter returns a limiter with the account defaults: blocked for
// loginBlockDuration after loginMaxFailures.
func newLoginRateLimiter() *loginRateLimiter {
	return newLoginRateLimiterWith(loginMaxFailures, loginBlockDuration)
}

func newLoginRateLimiterWith(maxFailures int, block time.Duration) *loginRateLimiter {
	rl := &loginRateLimiter{
		attempts:      make(map[string]*loginAttempt),
		maxFailures:   maxFailures,
		blockDuration: block,
	}
	go rl.cleanup()
	return rl
}

// cleanup removes stale entries every 5 minutes
func (rl *loginRateLimiter) cleanup() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		rl.prune(time.Now())
	}
}

// prune drops entries that can no longer affect a decision: no try is running,
// the block, if any, has lapsed and the failure window has closed. A blocked
// entry is kept for the whole block even when its window is long past, or
// pruning would lift it early.
func (rl *loginRateLimiter) prune(now time.Time) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	for ip, a := range rl.attempts {
		if a.inFlight == 0 && now.After(a.blockedUntil) && now.Sub(a.firstFailure) > loginWindowDuration {
			delete(rl.attempts, ip)
		}
	}
}

// loginTry is one attempt begun on a limiter. fail records it as a failure; end
// releases it either way and is safe to defer.
type loginTry struct {
	rl       *loginRateLimiter
	key      string
	reserved bool
}

// begin starts a try for key. It is refused while key is blocked, and while the
// tries still running would take its failures past the limit, so concurrent
// requests cannot all pass a check made before any of them has failed. A
// refused try can still fail, for a caller that proceeds anyway.
func (rl *loginRateLimiter) begin(key string) (*loginTry, bool) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	t := &loginTry{rl: rl, key: key}
	now := time.Now()
	a := rl.attempts[key]
	if a == nil {
		a = &loginAttempt{}
		rl.attempts[key] = a
	} else if a.failures > 0 && now.After(a.blockedUntil) && now.Sub(a.firstFailure) > loginWindowDuration {
		a.failures, a.blockedUntil = 0, time.Time{}
	}
	// Once a block lapses inside the window, one try at a time: its failure
	// blocks again.
	if now.Before(a.blockedUntil) || a.inFlight >= max(rl.maxFailures-a.failures, 1) {
		return t, false
	}
	a.inFlight++
	t.reserved = true
	return t, true
}

// fail records the try as a failure and reports whether key is now blocked.
func (t *loginTry) fail() bool {
	t.rl.mu.Lock()
	defer t.rl.mu.Unlock()
	t.releaseLocked()
	return t.rl.recordFailureLocked(t.key)
}

// end releases the try. Later calls do nothing.
func (t *loginTry) end() {
	t.rl.mu.Lock()
	defer t.rl.mu.Unlock()
	t.releaseLocked()
}

func (t *loginTry) releaseLocked() {
	if !t.reserved {
		return
	}
	t.reserved = false
	a := t.rl.attempts[t.key]
	if a == nil || a.inFlight == 0 {
		return
	}
	a.inFlight--
	if a.inFlight == 0 && a.failures == 0 && a.blockedUntil.IsZero() {
		delete(t.rl.attempts, t.key)
	}
}

// recordFailure records a failed login attempt and returns true if now blocked
func (rl *loginRateLimiter) recordFailure(key string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	return rl.recordFailureLocked(key)
}

func (rl *loginRateLimiter) recordFailureLocked(key string) bool {
	now := time.Now()
	a, exists := rl.attempts[key]
	if !exists {
		a = &loginAttempt{}
		rl.attempts[key] = a
	}

	if a.failures == 0 || now.Sub(a.firstFailure) > loginWindowDuration {
		a.failures, a.firstFailure = 1, now
	} else {
		a.failures++
	}
	if a.failures >= rl.maxFailures {
		a.blockedUntil = now.Add(rl.blockDuration)
		return true
	}
	return false
}

// reset clears a key's failures after a successful login. Tries still running
// keep their reservation.
func (rl *loginRateLimiter) reset(ip string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if a := rl.attempts[ip]; a != nil && a.inFlight > 0 {
		*a = loginAttempt{inFlight: a.inFlight}
		return
	}
	delete(rl.attempts, ip)
}

// knownAddresses remembers the addresses each account recently completed a
// sign in from, keeping the most recent knownAddressPerUser for knownAddressTTL.
type knownAddresses struct {
	mu   sync.Mutex
	seen map[string]map[string]time.Time
}

func newKnownAddresses() *knownAddresses {
	k := &knownAddresses{seen: make(map[string]map[string]time.Time)}
	go func() {
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			k.prune(time.Now())
		}
	}()
	return k
}

func (k *knownAddresses) remember(username, ip string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	addrs := k.seen[username]
	if addrs == nil {
		addrs = make(map[string]time.Time)
		k.seen[username] = addrs
	}
	addrs[ip] = time.Now()
	for len(addrs) > knownAddressPerUser {
		oldest := ""
		for a, t := range addrs {
			if oldest == "" || t.Before(addrs[oldest]) {
				oldest = a
			}
		}
		delete(addrs, oldest)
	}
}

func (k *knownAddresses) known(username, ip string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	t, ok := k.seen[username][ip]
	return ok && time.Since(t) < knownAddressTTL
}

func (k *knownAddresses) prune(now time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for user, addrs := range k.seen {
		for a, t := range addrs {
			if now.Sub(t) >= knownAddressTTL {
				delete(addrs, a)
			}
		}
		if len(addrs) == 0 {
			delete(k.seen, user)
		}
	}
}

// hashInviteToken returns the SHA-256 hex digest of a raw invite token.
func hashInviteToken(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// generateInviteToken creates a cryptographically random invite token
// and returns (plaintext, sha256Hash).
func generateInviteToken() (string, string, error) {
	b := make([]byte, inviteTokenBytes)
	if _, err := rand.Read(b); err != nil {
		return "", "", err
	}
	plain := hex.EncodeToString(b)
	return plain, hashInviteToken(plain), nil
}

// pepperPassword applies HMAC-SHA256 with the server pepper before bcrypt.
// If no pepper is configured, the password is returned as-is.
// This provides defense-in-depth: even if the DB is compromised,
// the attacker cannot crack hashes without the pepper.
func pepperPassword(password string) string {
	pepper := os.Getenv("BIFRACT_PASSWORD_PEPPER")
	if pepper == "" {
		return password
	}
	mac := hmac.New(sha256.New, []byte(pepper))
	mac.Write([]byte(password))
	// Return hex-encoded HMAC so it stays within bcrypt's 72-byte limit
	return hex.EncodeToString(mac.Sum(nil))
}

// hashPassword applies optional pepper then bcrypt with cost 12.
func hashPassword(password string) (string, error) {
	peppered := pepperPassword(password)
	hash, err := bcrypt.GenerateFromPassword([]byte(peppered), bcryptCost)
	if err != nil {
		return "", err
	}
	return string(hash), nil
}

var (
	dummyHashOnce sync.Once
	dummyHash     string
	// dummyHashCost matches real hashes so the timing does too. Tests lower it.
	dummyHashCost = bcryptCost
)

// dummyPasswordHash is checked in place of a real hash when there is none, so a
// login for an unknown or password-less account takes as long as a real one.
func dummyPasswordHash() string {
	dummyHashOnce.Do(func() {
		b := make([]byte, 32)
		rand.Read(b)
		h, err := bcrypt.GenerateFromPassword([]byte(hex.EncodeToString(b)), dummyHashCost)
		if err != nil {
			log.Printf("[Auth] Failed to build the dummy password hash: %v", err)
		}
		dummyHash = string(h)
	})
	return dummyHash
}

// verifyPassword checks a plaintext password against a bcrypt hash,
// applying the pepper if configured.
func verifyPassword(storedHash, password string) error {
	peppered := pepperPassword(password)
	return bcrypt.CompareHashAndPassword([]byte(storedHash), []byte(peppered))
}

const (
	sessionCookieName = "bifract_session"
	// mfaPendingDuration bounds how long a password-only session may sit
	// waiting for a code.
	mfaPendingDuration = 5 * time.Minute
)

type Session struct {
	Username        string
	CreatedAt       time.Time
	ExpiresAt       time.Time
	SelectedFractal string // fractal UUID selected for this session (empty when prism is selected)
	SelectedPrism   string // prism UUID selected for this session (empty when fractal is selected)
	// MFAPending marks a session that passed the password but not the second
	// factor. It authorizes nothing until a code is verified.
	MFAPending bool
}

// ErrAPIKeyRejected marks an API key that is unknown, inactive, or expired. Any
// other validation error means the key could not be checked.
var ErrAPIKeyRejected = errors.New("invalid API key")

// APIKeyValidator interface for validating API keys (to avoid circular dependency)
type APIKeyValidator interface {
	ValidateAPIKey(ctx context.Context, key string) (*ValidatedAPIKey, error)
	UpdateLastUsed(ctx context.Context, keyID string) error
}

type AuthHandler struct {
	pg              *storage.PostgresClient
	ch              *storage.ClickHouseClient
	store           SessionStore
	fractalManager  *fractals.Manager
	apiKeyValidator APIKeyValidator
	secureCookies   bool
	// loginLimiter counts failed logins per client address; accountLimiter
	// counts them per username, so guesses at one account spread over many
	// addresses still stop. A success clears only the account's count: an
	// address's count survives it, or anyone with an account of their own
	// could interleave correct logins to keep guessing at someone else's.
	loginLimiter   *loginRateLimiter
	accountLimiter *loginRateLimiter
	// unknownLimiter blocks usernames that do not exist exactly as
	// accountLimiter blocks real ones, so a block does not confirm an account.
	unknownLimiter *loginRateLimiter
	knownAddrs     *knownAddresses
	// mfaLimiter is keyed by username, not IP: an attacker who already has the
	// password is otherwise free to walk the six digit space from new addresses.
	mfaLimiter      *loginRateLimiter
	keyLimiterMu    sync.Mutex
	keyLimiter      *ingest.RateLimiter
	keyLimiterRate  int
	systemFractalID string
	rbacResolver    *rbac.Resolver
	clientCADir     string // path to client CA dir for mTLS cert generation
}

type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type RegisterRequest struct {
	Username    string `json:"username"`
	DisplayName string `json:"display_name,omitempty"`
	Role        string `json:"role"` // "admin" or "user"
}

type AcceptInviteRequest struct {
	Token    string `json:"token"`
	Password string `json:"password"`
}

type ResetInviteRequest struct {
	Username string `json:"username"`
}

type Response struct {
	Success bool        `json:"success"`
	Message string      `json:"message,omitempty"`
	Error   string      `json:"error,omitempty"`
	User    interface{} `json:"user,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}

func NewAuthHandlerWithAPIKeys(pg *storage.PostgresClient, ch *storage.ClickHouseClient, fractalManager *fractals.Manager, apiKeyValidator APIKeyValidator) *AuthHandler {
	handler := &AuthHandler{
		pg:              pg,
		ch:              ch,
		store:           newPgSessionStore(pg.DB()),
		fractalManager:  fractalManager,
		apiKeyValidator: apiKeyValidator,
		secureCookies:   os.Getenv("BIFRACT_SECURE_COOKIES") == "true",
		loginLimiter:    newLoginRateLimiterWith(loginIPMaxFailures, loginBlockDuration),
		accountLimiter:  newLoginRateLimiterWith(loginMaxFailures, loginAccountBlockDuration),
		unknownLimiter:  newLoginRateLimiterWith(loginMaxFailures, loginAccountBlockDuration),
		knownAddrs:      newKnownAddresses(),
		mfaLimiter:      newLoginRateLimiter(),
		rbacResolver:    rbac.NewResolver(pg),
		clientCADir:     os.Getenv("BIFRACT_CLIENT_CA_DIR"),
	}

	// Resolve system fractal ID for auth event logging
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if sysFractal, err := fractalManager.GetFractalByName(ctx, "system"); err == nil {
		handler.systemFractalID = sysFractal.ID
	} else {
		log.Printf("[Auth] Warning: could not resolve system fractal: %v", err)
	}

	// Migrate the default admin hash if a pepper is now configured
	handler.migrateDefaultAdminHash()

	// Start cleanup goroutine for expired sessions
	go handler.cleanupExpiredSessions()

	return handler
}

// migrateDefaultAdminHash replaces the default admin password hash from
// init-postgres.sql with the deployment-generated hash. This handles two cases:
//   - BIFRACT_ADMIN_PASSWORD_HASH is set (K8s/production): use the provided hash
//     directly (already peppered by the setup wizard)
//   - Only BIFRACT_PASSWORD_PEPPER is set: re-hash the default password with the
//     pepper so login works, keeping the forced change on first login
//
// This is a no-op if the admin password has already been changed from the default.
func (h *AuthHandler) migrateDefaultAdminHash() {
	adminHash := os.Getenv("BIFRACT_ADMIN_PASSWORD_HASH")
	pepper := os.Getenv("BIFRACT_PASSWORD_PEPPER")
	if adminHash == "" && pepper == "" {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var storedHash string
	err := h.pg.DB().QueryRowContext(ctx,
		"SELECT password_hash FROM users WHERE username = 'admin'").Scan(&storedHash)
	if err != nil {
		return
	}

	// Only migrate if the stored hash still matches the default unpeppered password.
	if bcrypt.CompareHashAndPassword([]byte(storedHash), []byte(defaultAdminPassword)) != nil {
		// Older releases re-peppered the default and cleared the forced change with
		// it; while the password is still the default, put the flag back.
		if pepper != "" && verifyPassword(storedHash, defaultAdminPassword) == nil {
			if _, err := h.pg.DB().ExecContext(ctx,
				"UPDATE users SET force_password_change = TRUE WHERE username = 'admin' AND password_hash = $1",
				storedHash); err != nil {
				log.Printf("[Auth] Warning: failed to restore the forced change of the default admin password: %v", err)
			}
		}
		return
	}

	var newHash string
	// Re-peppering leaves the password the well-known default, so the forced
	// change on first login must survive it. Only a deployment-generated hash is
	// a new password that may clear the flag.
	update := "UPDATE users SET password_hash = $1 WHERE username = 'admin' AND password_hash = $2"
	if adminHash != "" {
		// Use the pre-computed hash from the setup wizard
		newHash = adminHash
		update = "UPDATE users SET password_hash = $1, force_password_change = FALSE WHERE username = 'admin' AND password_hash = $2"
	} else {
		// Re-hash the default password with the pepper
		hashed, err := hashPassword(defaultAdminPassword)
		if err != nil {
			log.Printf("[Auth] Warning: failed to re-hash default admin password: %v", err)
			return
		}
		newHash = hashed
	}

	_, err = h.pg.DB().ExecContext(ctx, update, newHash, storedHash)
	if err != nil {
		log.Printf("[Auth] Warning: failed to update default admin hash: %v", err)
		return
	}
	log.Printf("[Auth] Migrated default admin password hash for deployment")
}

func (h *AuthHandler) cleanupExpiredSessions() {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		h.store.Cleanup()
	}
}

// logAuthEvent inserts an authentication event into the system fractal (fire-and-forget).
func (h *AuthHandler) logAuthEvent(event, user, ip, detail string) {
	if h.ch == nil || h.systemFractalID == "" {
		return
	}

	fields := map[string]string{
		"event":  event,
		"user":   user,
		"src_ip": ip,
	}
	if detail != "" {
		fields["detail"] = detail
	}

	now := time.Now()
	rawLog := authEventRawLog(event, user, ip, detail)
	entry := storage.LogEntry{
		Timestamp: now,
		RawLog:    rawLog,
		LogID:     storage.GenerateLogID(now, rawLog),
		Fields:    fields,
		FractalID: h.systemFractalID,
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.ch.InsertLogs(ctx, []storage.LogEntry{entry}); err != nil {
			log.Printf("[Auth] failed to log auth event: %v", err)
		}
	}()
}

// authEventRawLog renders the raw JSON line for an auth event. The username and
// detail come from the request (a failed login records whatever username was
// typed), so they are encoded rather than formatted in: a quote in them would
// otherwise break the line or forge fields such as "event" in the audit record.
func authEventRawLog(event, user, ip, detail string) string {
	b, _ := json.Marshal(struct {
		Event  string `json:"event"`
		User   string `json:"user"`
		SrcIP  string `json:"src_ip"`
		Detail string `json:"detail"`
	}{event, user, ip, detail})
	return string(b)
}

// invalidateUserSessions removes all sessions for a given username
func (h *AuthHandler) invalidateUserSessions(username string) {
	h.store.DeleteByUsername(username)
}

func (h *AuthHandler) generateSessionID() (string, error) {
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

// createSessionWithMFA builds a session, optionally in the half-authenticated
// state that only the MFA endpoints accept. A pending session gets a short
// expiry so an abandoned login does not leave a usable ticket lying around.
func (h *AuthHandler) createSessionWithMFA(username string, mfaPending bool) (string, *Session, error) {
	sessionID, err := h.generateSessionID()
	if err != nil {
		return "", nil, err
	}

	// Get default fractal ID for the session
	var selectedFractal string
	if h.fractalManager != nil {
		defaultFractal, err := h.fractalManager.GetDefaultFractal(context.Background())
		if err == nil {
			selectedFractal = defaultFractal.ID
		}
	}

	// For non-admin users, verify they have access to the selected fractal.
	// If not, find the first fractal they can access.
	if h.rbacResolver != nil && selectedFractal != "" {
		user, err := h.pg.GetUser(context.Background(), username)
		if err == nil && !user.IsAdmin {
			role, _ := h.rbacResolver.ResolveFractalRole(context.Background(), username, selectedFractal)
			if role == rbac.RoleNone {
				accessible, _ := h.rbacResolver.GetAccessibleFractals(context.Background(), username)
				if len(accessible) > 0 {
					selectedFractal = accessible[0].FractalID
				} else {
					selectedFractal = ""
				}
			}
		}
	}

	expiry := settings.SessionLifetime()
	if mfaPending {
		expiry = mfaPendingDuration
	}

	now := time.Now()
	session := &Session{
		Username:        username,
		CreatedAt:       now,
		ExpiresAt:       now.Add(expiry),
		SelectedFractal: selectedFractal,
		MFAPending:      mfaPending,
	}

	// A cookie for a session that was never stored would bounce straight back to login.
	if err := h.store.Set(sessionID, session); err != nil {
		return "", nil, fmt.Errorf("store session: %w", err)
	}
	return sessionID, session, nil
}

// startSession stores a new session for username and hands it to the browser.
func (h *AuthHandler) startSession(w http.ResponseWriter, username string, mfaPending bool, sameSite http.SameSite) (*Session, error) {
	sessionID, session, err := h.createSessionWithMFA(username, mfaPending)
	if err != nil {
		return nil, err
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    sessionID,
		Path:     "/",
		HttpOnly: true,
		Secure:   h.secureCookies,
		SameSite: sameSite,
		MaxAge:   int(session.ExpiresAt.Sub(session.CreatedAt).Seconds()),
	})
	return session, nil
}

// setNewSessionCookie starts a full session for username and hands it to the browser.
func (h *AuthHandler) setNewSessionCookie(w http.ResponseWriter, username string) error {
	_, err := h.startSession(w, username, false, http.SameSiteStrictMode)
	return err
}

// StartSSOSession starts a full session after an SSO sign in. Its cookie is
// SameSite=Lax, the strictest mode that survives the IdP's cross-site redirect.
func (h *AuthHandler) StartSSOSession(w http.ResponseWriter, username string) error {
	_, err := h.startSession(w, username, false, http.SameSiteLaxMode)
	return err
}

// IsSecureCookies returns whether secure cookie mode is enabled.
func (h *AuthHandler) IsSecureCookies() bool {
	return h.secureCookies
}

// RBACResolver returns the RBAC resolver for use by other handlers.
func (h *AuthHandler) RBACResolver() *rbac.Resolver {
	return h.rbacResolver
}

// LogAuthEvent logs an authentication event to the system fractal (exported for OIDC handler).
func (h *AuthHandler) LogAuthEvent(event, user, ip, detail string) {
	h.logAuthEvent(event, user, ip, detail)
}

// SessionUser resolves the browser session cookie to a user, or nil when the
// request carries no usable session. Unlike AuthMiddleware it never writes a
// response, so page routes can redirect to the login screen instead of handing
// a browser navigation a JSON 401. A non-nil error means the session could not
// be checked, which the caller must not treat as logged out.
func (h *AuthHandler) SessionUser(r *http.Request) (*storage.User, error) {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil {
		return nil, nil
	}
	session, exists, err := h.getSession(cookie.Value)
	if err != nil || !exists {
		return nil, err
	}
	if session.MFAPending {
		return nil, nil
	}
	user, err := h.pg.GetUser(r.Context(), session.Username)
	if errors.Is(err, storage.ErrUserNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !user.Enabled || user.ForcePasswordChange || mfaEnrollmentRequired(user) {
		return nil, nil
	}
	return user, nil
}

func (h *AuthHandler) getSession(sessionID string) (*Session, bool, error) {
	return h.store.Get(sessionID)
}

// writeAuthUnavailable answers a request whose credentials could not be checked.
// It must not be a 401 or 403: the client treats 401 as logged out (an SSO
// provider then silently re-logs it in, looping the browser) and a scope 403 as
// a deleted fractal.
func writeAuthUnavailable(w http.ResponseWriter, err error) {
	log.Printf("Warning: auth lookup failed: %v", err)
	w.Header().Set("Retry-After", "2")
	api.WriteError(w, http.StatusServiceUnavailable, "Authentication temporarily unavailable")
}

func (h *AuthHandler) deleteSession(sessionID string) {
	h.store.Delete(sessionID)
}

// clientIP is the address the login limiter keys on and auth events record.
// Forwarding headers count only from a trusted proxy (see pkg/clientip).
func clientIP(r *http.Request) string {
	return clientip.FromRequest(r)
}

// HandleLogin handles user login
func (h *AuthHandler) HandleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	ip := clientIP(r)
	addrTry, ok := h.loginLimiter.begin(ip)
	defer addrTry.end()
	if !ok {
		h.logAuthEvent("login_failed", "", ip, "rate limited")
		api.WriteError(w, http.StatusTooManyRequests, "Too many failed login attempts. Please try again later.")
		return
	}

	var req LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	// Until the password is right, every refusal answers and costs the same, so login cannot list usernames.
	user, err := h.pg.GetUser(r.Context(), req.Username)
	if errors.Is(err, storage.ErrUserNotFound) {
		user = nil
	} else if err != nil {
		writeAuthUnavailable(w, err)
		return
	}

	// Checked before the password, so a blocked account answers the same
	// whether or not this guess was right. Unknown names have a limiter of their
	// own, so garbage names cannot crowd out real accounts.
	limiter, key := h.unknownLimiter, unknownUserKey(req.Username)
	if user != nil {
		limiter, key = h.accountLimiter, user.Username
	}
	acctTry, ok := limiter.begin(key)
	defer acctTry.end()
	if !ok && (user == nil || !h.knownAddrs.known(user.Username, ip)) {
		h.logAuthEvent("login_failed", req.Username, ip, "account rate limited")
		api.WriteError(w, http.StatusTooManyRequests, "Too many failed login attempts. Please try again later.")
		return
	}

	reason := "invalid username or password"
	hash, usable := dummyPasswordHash(), false
	switch {
	case user == nil:
	case user.AuthProvider == "oidc":
		reason = "sso account"
	case user.PasswordHash == "!invite":
		reason = "pending invite"
	default:
		hash, usable = user.PasswordHash, true
	}
	if err := verifyPassword(hash, req.Password); err != nil || !usable {
		addrTry.fail()
		h.logAuthEvent("login_failed", req.Username, ip, reason)
		if acctTry.fail() && user != nil {
			h.logAuthEvent("login_account_blocked", user.Username, ip,
				fmt.Sprintf("%d failed passwords; sign in blocked for %s", loginMaxFailures, loginAccountBlockDuration))
		}
		api.WriteError(w, http.StatusUnauthorized, "Invalid username or password")
		return
	}

	// Only someone who knows the password learns the account is disabled.
	if !user.Enabled {
		h.logAuthEvent("login_failed", user.Username, ip, "account disabled")
		api.WriteError(w, http.StatusForbidden, "This account has been disabled. Please contact an administrator.")
		return
	}

	// Password accepted. A user with an authenticator is not logged in yet: the
	// session stays half-authenticated until a code is verified. Only the
	// account's failures are forgiven; the address keeps its count.
	h.accountLimiter.reset(user.Username)
	mfaPending := user.TOTPEnrolled

	if mfaPending {
		h.logAuthEvent("mfa_challenge", user.Username, ip, "")
	} else {
		h.logAuthEvent("login_success", user.Username, ip, "")
		h.knownAddrs.remember(user.Username, ip)
		if err := h.pg.UpdateLastLogin(r.Context(), user.Username); err != nil {
			log.Printf("Failed to update last login for %s: %v", user.Username, err)
		}
	}

	session, err := h.startSession(w, user.Username, mfaPending, http.SameSiteStrictMode)
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to create session")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	resp := Response{
		Success: true,
		Message: "Login successful",
		User: map[string]interface{}{
			"username":         user.Username,
			"display_name":     user.DisplayName,
			"gravatar_color":   user.GravatarColor,
			"gravatar_initial": user.GravatarInitial,
			"is_admin":         user.IsAdmin,
		},
	}
	if mfaPending {
		resp.Message = "Enter your verification code"
		resp.User.(map[string]interface{})["mfa_required"] = true
	} else {
		resp.User.(map[string]interface{})["session_started_at"] = formatSessionTime(session.CreatedAt)
		resp.User.(map[string]interface{})["session_expires_at"] = formatSessionTime(session.ExpiresAt)
		if mfaEnrollmentRequired(user) {
			resp.User.(map[string]interface{})["mfa_enrollment_required"] = true
		}
	}
	if user.ForcePasswordChange {
		resp.User.(map[string]interface{})["force_password_change"] = true
	}
	json.NewEncoder(w).Encode(resp)
}

// HandleLogout handles user logout
func (h *AuthHandler) HandleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	cookie, err := r.Cookie(sessionCookieName)
	if err == nil {
		h.deleteSession(cookie.Value)
	}

	// Clear cookie
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   h.secureCookies,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
	})

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "Logout successful",
	})
}

// HandleCurrentUser returns the current authenticated user
func (h *AuthHandler) HandleCurrentUser(w http.ResponseWriter, r *http.Request) {
	user := r.Context().Value("user").(*storage.User)

	fractalRole := ""
	if role, ok := r.Context().Value("fractal_role").(string); ok {
		fractalRole = role
	}
	prismRole := ""
	if role, ok := r.Context().Value("prism_role").(string); ok {
		prismRole = role
	}
	// Expose the server's session scope so the UI can render the correct
	// current fractal/prism on page load without a split-brain between
	// client localStorage and the server session.
	selectedFractal, _ := r.Context().Value("selected_fractal").(string)
	selectedPrism, _ := r.Context().Value("selected_prism").(string)

	userData := map[string]interface{}{
		"username":         user.Username,
		"display_name":     user.DisplayName,
		"gravatar_color":   user.GravatarColor,
		"gravatar_initial": user.GravatarInitial,
		"is_admin":         user.IsAdmin,
		"fractal_role":     fractalRole,
		"prism_role":       prismRole,
		"selected_fractal": selectedFractal,
		"selected_prism":   selectedPrism,
		"display_timezone": storage.SafeTimezone(user.DisplayTimezone),
	}
	if user.ForcePasswordChange {
		userData["force_password_change"] = true
	}
	if pending, _ := r.Context().Value("mfa_pending").(bool); pending {
		userData["mfa_required"] = true
	} else if mfaEnrollmentRequired(user) {
		userData["mfa_enrollment_required"] = true
	}
	if expires, ok := r.Context().Value("session_expires_at").(time.Time); ok {
		userData["session_expires_at"] = formatSessionTime(expires)
	}
	if started, ok := r.Context().Value("session_started_at").(time.Time); ok {
		userData["session_started_at"] = formatSessionTime(started)
	}

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		User:    userData,
	})
}

// formatSessionTime renders a session's start or end for the client's sign-out warning.
func formatSessionTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// HandleRegister handles new user registration (admin only).
// Creates the user with a one-time invite token instead of a password.
// The admin receives the invite URL to share with the new user.
func (h *AuthHandler) HandleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var req RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.Username == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}

	if req.Role != "admin" && req.Role != "user" {
		req.Role = "user"
	}

	// Generate invite token
	plainToken, tokenHash, err := generateInviteToken()
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to generate invite token")
		return
	}

	newUser := storage.User{
		Username:    req.Username,
		DisplayName: req.DisplayName,
		IsAdmin:     req.Role == "admin",
	}

	expiresAt := time.Now().Add(inviteExpiry)
	if err := h.pg.CreateUserWithInvite(r.Context(), newUser, tokenHash, expiresAt); err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to create user")
		return
	}

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "User created successfully",
		Data: map[string]interface{}{
			"invite_token": plainToken,
			"invite_url":   "/login.html?invite=" + plainToken,
			"expires_at":   expiresAt,
		},
	})
}

// HandleValidateInvite checks whether an invite token is valid (public, no auth).
func (h *AuthHandler) HandleValidateInvite(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("token")
	if token == "" {
		api.WriteError(w, http.StatusBadRequest, "Token is required")
		return
	}

	tokenHash := hashInviteToken(token)
	user, err := h.pg.GetUserByInviteToken(r.Context(), tokenHash)
	if err != nil {
		api.WriteError(w, http.StatusNotFound, "Invalid or expired invite link")
		return
	}

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Data: map[string]interface{}{
			"username":     user.Username,
			"display_name": user.DisplayName,
		},
	})
}

// HandleAcceptInvite lets a new user set their password via an invite token (public, no auth).
func (h *AuthHandler) HandleAcceptInvite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var req AcceptInviteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.Token == "" || req.Password == "" {
		api.WriteError(w, http.StatusBadRequest, "Token and password are required")
		return
	}

	if len(req.Password) < minPasswordLength {
		api.WriteError(w, http.StatusBadRequest, fmt.Sprintf("Password must be at least %d characters", minPasswordLength))
		return
	}

	tokenHash := hashInviteToken(req.Token)

	// Verify the token is valid before hashing the password
	if _, err := h.pg.GetUserByInviteToken(r.Context(), tokenHash); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid or expired invite link")
		return
	}

	passwordHash, err := hashPassword(req.Password)
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to set password")
		return
	}

	if err := h.pg.AcceptInvite(r.Context(), tokenHash, passwordHash); err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to set password")
		return
	}

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "Password set successfully. You can now sign in.",
	})
}

// HandleResetInvite regenerates the invite token for a pending user (admin only).
func (h *AuthHandler) HandleResetInvite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var req ResetInviteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.Username == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}

	plainToken, tokenHash, err := generateInviteToken()
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to generate invite token")
		return
	}

	expiresAt := time.Now().Add(inviteExpiry)
	if err := h.pg.RegenerateInvite(r.Context(), req.Username, tokenHash, expiresAt); err != nil {
		api.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "Invite regenerated successfully",
		Data: map[string]interface{}{
			"invite_token": plainToken,
			"invite_url":   "/login.html?invite=" + plainToken,
			"expires_at":   expiresAt,
		},
	})
}

// UpdatePreferencesRequest carries the caller display preferences to change.
type UpdatePreferencesRequest struct {
	DisplayTimezone *string `json:"display_timezone"`
}

// HandleUpdatePreferences stores per-user display preferences. Display timezone
// is the only one today; it changes how the UI renders timestamps and nothing
// about how they are stored or queried.
func (h *AuthHandler) HandleUpdatePreferences(w http.ResponseWriter, r *http.Request) {
	user := r.Context().Value("user").(*storage.User)

	var req UpdatePreferencesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.DisplayTimezone != nil {
		tz := strings.TrimSpace(*req.DisplayTimezone)
		if !storage.ValidTimezone(tz) {
			api.WriteError(w, http.StatusBadRequest, "Unknown timezone")
			return
		}
		if err := h.pg.SetUserDisplayTimezone(r.Context(), user.Username, tz); err != nil {
			log.Printf("Failed to save display timezone for %s: %v", user.Username, err)
			api.WriteError(w, http.StatusInternalServerError, "Failed to save preferences")
			return
		}
		user.DisplayTimezone = tz
	}

	api.WriteJSON(w, http.StatusOK, Response{Success: true})
}

// ChangePasswordRequest carries a self-service password change.
type ChangePasswordRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}

// HandleChangePassword lets an authenticated user change their own password.
func (h *AuthHandler) HandleChangePassword(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	user := r.Context().Value("user").(*storage.User)

	// Block OIDC users
	if user.AuthProvider == "oidc" {
		api.WriteError(w, http.StatusBadRequest, "Password changes are not available for SSO accounts")
		return
	}

	var req ChangePasswordRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.CurrentPassword == "" || req.NewPassword == "" {
		api.WriteError(w, http.StatusBadRequest, "Current password and new password are required")
		return
	}

	if len(req.NewPassword) < minPasswordLength {
		api.WriteError(w, http.StatusBadRequest, fmt.Sprintf("New password must be at least %d characters", minPasswordLength))
		return
	}

	// Verify current password
	if err := verifyPassword(user.PasswordHash, req.CurrentPassword); err != nil {
		ip := clientIP(r)
		h.logAuthEvent("password_change_failed", user.Username, ip, "invalid current password")
		api.WriteError(w, http.StatusUnauthorized, "Current password is incorrect")
		return
	}

	// Hash and store new password
	newHash, err := hashPassword(req.NewPassword)
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to update password")
		return
	}

	if err := h.pg.UpdatePasswordHash(r.Context(), user.Username, newHash); err != nil {
		log.Printf("[Auth] Failed to update password for %s: %v", user.Username, err)
		api.WriteError(w, http.StatusInternalServerError, "Failed to update password")
		return
	}

	// Invalidate all existing sessions so compromised sessions cannot be reused.
	h.invalidateUserSessions(user.Username)

	// A fresh session for the current user so they stay logged in.
	if err := h.setNewSessionCookie(w, user.Username); err != nil {
		log.Printf("[Auth] Failed to create new session after password change for %s: %v", user.Username, err)
	}

	h.logAuthEvent("password_changed", user.Username, clientIP(r), "")

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "Password changed successfully",
	})
}

// AdminResetPasswordRequest names the user whose password to reset.
type AdminResetPasswordRequest struct {
	Username string `json:"username"`
}

// HandleAdminResetPassword allows an admin to reset a non-SSO user's password
// by putting them back into the invite flow with a new invite token.
func (h *AuthHandler) HandleAdminResetPassword(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	admin := r.Context().Value("user").(*storage.User)

	var req AdminResetPasswordRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.Username == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}

	// Verify target user exists and is not an OIDC user
	targetUser, err := h.pg.GetUser(r.Context(), req.Username)
	if err != nil {
		api.WriteError(w, http.StatusNotFound, "User not found")
		return
	}

	if targetUser.AuthProvider == "oidc" {
		api.WriteError(w, http.StatusBadRequest, "Cannot reset password for SSO users")
		return
	}

	// Generate new invite token
	plainToken, tokenHash, err := generateInviteToken()
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to generate invite token")
		return
	}

	expiresAt := time.Now().Add(inviteExpiry)
	if err := h.pg.ResetUserToInvite(r.Context(), req.Username, tokenHash, expiresAt); err != nil {
		log.Printf("[Auth] Failed to reset password for %s: %v", req.Username, err)
		api.WriteError(w, http.StatusInternalServerError, "Failed to reset password")
		return
	}

	// Invalidate all sessions for the user
	h.invalidateUserSessions(req.Username)

	ip := clientIP(r)
	h.logAuthEvent("password_reset", req.Username, ip, fmt.Sprintf("reset by admin %s", admin.Username))

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "Password reset successfully. Share the invite link with the user.",
		Data: map[string]interface{}{
			"invite_token": plainToken,
			"invite_url":   "/login.html?invite=" + plainToken,
			"expires_at":   expiresAt,
		},
	})
}

// ScopeHeader lets a single request override the session's fractal/prism scope.
// Value is "fractal:<id>", "prism:<id>", or ScopeNone. The web UI sends it on
// every API call so that browser tabs sharing one session cookie can hold
// different scopes without silently repointing each other.
const ScopeHeader = "X-Bifract-Scope"

// ScopeNone is the header value for a client that holds no scope at all, such as
// a tab sitting at the fractal listing. It is distinct from omitting the header:
// omitting means "no opinion, use the session", which answers a scopeless client
// from whatever scope the session last held, in another tab or another page.
const ScopeNone = "none"

// ScopeInvalidHeader marks a rejection caused by ScopeHeader so the client can
// drop its stale context instead of surfacing a generic permission error.
const ScopeInvalidHeader = "X-Bifract-Scope-Invalid"

// ScopeHeaderExempt lists paths that must stay reachable while a client still
// holds a scope it can no longer use, otherwise a stale tab can never recover.
func ScopeHeaderExempt(path string) bool {
	return strings.HasPrefix(path, "/api/v1/auth/") ||
		path == "/api/v1/fractals" || path == "/api/v1/prisms" ||
		strings.HasSuffix(path, "/select")
}

// parseScopeHeader splits "fractal:<id>" / "prism:<id>". ScopeNone returns two
// empty ids. Otherwise exactly one of the returned ids is non-empty.
func parseScopeHeader(v string) (fractalID, prismID string, err error) {
	v = strings.TrimSpace(v)
	if v == ScopeNone {
		return "", "", nil
	}
	kind, id, ok := strings.Cut(v, ":")
	// Only the canonical 36-character form: uuid.Parse alone also takes braces and urn prefixes.
	if !ok || len(id) != 36 || uuid.Validate(id) != nil {
		return "", "", fmt.Errorf("invalid scope header")
	}
	switch kind {
	case "fractal":
		return id, "", nil
	case "prism":
		return "", id, nil
	default:
		return "", "", fmt.Errorf("unknown scope kind %q", kind)
	}
}

// canAccessScope reports whether the user holds at least viewer on the requested
// scope. A deleted fractal/prism resolves to no role, so stale ids fail here too.
// An error means the role could not be read, not that access is denied.
func (h *AuthHandler) canAccessScope(ctx context.Context, user *storage.User, fractalID, prismID string) (bool, error) {
	if user.IsAdmin {
		return true, nil
	}
	if h.rbacResolver == nil {
		return false, nil
	}
	var role rbac.Role
	var err error
	if fractalID != "" {
		role, err = h.rbacResolver.ResolveFractalRole(ctx, user.Username, fractalID)
	} else {
		role, err = h.rbacResolver.ResolvePrismRole(ctx, user.Username, prismID)
	}
	if err != nil {
		return false, err
	}
	return rbac.HasAccess(user, role, rbac.RoleViewer), nil
}

func writeScopeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(ScopeInvalidHeader, "1")
	api.WriteError(w, status, msg)
}

// AuthMiddleware validates session or API key and loads user into context
func (h *AuthHandler) AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Try session authentication first (existing flow)
		if cookie, err := r.Cookie(sessionCookieName); err == nil {
			session, exists, err := h.getSession(cookie.Value)
			if err != nil {
				writeAuthUnavailable(w, err)
				return
			}
			if exists {
				// Session auth successful - load user from database
				user, err := h.pg.GetUser(r.Context(), session.Username)
				if err != nil && !errors.Is(err, storage.ErrUserNotFound) {
					writeAuthUnavailable(w, err)
					return
				}
				if err == nil {
					// Lock out users whose account was disabled. Because the
					// user is loaded fresh from the DB each request, this takes
					// effect on the next request even with an active session.
					// Logout stays reachable so the client can clear its cookie.
					if !user.Enabled && r.URL.Path != "/api/v1/auth/logout" {
						api.WriteError(w, http.StatusForbidden, "Your account has been disabled.")
						return
					}

					ctx := context.WithValue(r.Context(), "user", user)
					ctx = context.WithValue(ctx, "auth_type", "session")
					ctx = context.WithValue(ctx, storage.AttributionUserKey, user.Username)
					ctx = context.WithValue(ctx, "mfa_pending", session.MFAPending)
					ctx = context.WithValue(ctx, "session_expires_at", session.ExpiresAt)
					ctx = context.WithValue(ctx, "session_started_at", session.CreatedAt)

					// A session that has passed the password but not the second
					// factor authorizes nothing beyond finishing that step. The
					// check is here, ahead of any scope or role resolution, so a
					// half-authenticated session cannot reach the rest of the API
					// through any route.
					if session.MFAPending && !mfaVerifyPaths[r.URL.Path] {
						api.WriteError(w, http.StatusForbidden, "Two-factor verification required")
						return
					}

					// Per-request scope. The session scope is the default, but a
					// request may override it with the X-Bifract-Scope header so
					// that browser tabs sharing one session cookie can hold
					// different fractals/prisms. The override is authorized here,
					// never trusted blindly.
					scopeFractal, scopePrism := session.SelectedFractal, session.SelectedPrism
					if hdr := r.Header.Get(ScopeHeader); hdr != "" && !ScopeHeaderExempt(r.URL.Path) {
						hdrFractal, hdrPrism, err := parseScopeHeader(hdr)
						if err != nil {
							writeScopeError(w, http.StatusBadRequest, "Malformed scope header")
							return
						}
						// ScopeNone parses to no ids and authorizes nothing. It
						// drops the session scope rather than replacing it, and
						// marks the request so no handler resolves a default
						// fractal in its place.
						if hdrFractal == "" && hdrPrism == "" {
							ctx = fractals.WithNoScope(ctx)
						} else if ok, err := h.canAccessScope(ctx, user, hdrFractal, hdrPrism); err != nil {
							writeAuthUnavailable(w, err)
							return
						} else if !ok {
							writeScopeError(w, http.StatusForbidden, "No access to the requested fractal or prism")
							return
						}
						scopeFractal, scopePrism = hdrFractal, hdrPrism
					}
					ctx = context.WithValue(ctx, "selected_fractal", scopeFractal)
					ctx = context.WithValue(ctx, "selected_prism", scopePrism)

					// Resolve fractal/prism role for RBAC
					if user.IsAdmin {
						ctx = context.WithValue(ctx, "fractal_role", "admin")
						ctx = context.WithValue(ctx, "prism_role", "admin")
					} else if h.rbacResolver != nil {
						if scopeFractal != "" {
							role, err := h.rbacResolver.ResolveFractalRole(ctx, user.Username, scopeFractal)
							if err != nil {
								writeAuthUnavailable(w, err)
								return
							}
							ctx = context.WithValue(ctx, "fractal_role", string(role))
						}
						if scopePrism != "" {
							role, err := h.rbacResolver.ResolvePrismRole(ctx, user.Username, scopePrism)
							if err != nil {
								writeAuthUnavailable(w, err)
								return
							}
							ctx = context.WithValue(ctx, "prism_role", string(role))
						}
					}

					// Block users who must change their password from accessing
					// any endpoint except auth essentials (change password, get
					// current user so the UI can detect the flag, and logout).
					// A session still waiting on its second factor was narrowed
					// to mfaVerifyPaths above; those stay open here, or a user
					// who must both verify and change their password could do
					// neither: the change needs a verified session.
					if user.ForcePasswordChange &&
						!(session.MFAPending && mfaVerifyPaths[r.URL.Path]) &&
						r.URL.Path != "/api/v1/auth/change-password" &&
						r.URL.Path != "/api/v1/auth/user" &&
						r.URL.Path != "/api/v1/auth/logout" {
						api.WriteError(w, http.StatusForbidden, "Password change required")
						return
					}

					// Same shape for a deployment that requires an authenticator:
					// a user who has not enrolled reaches only the enrollment
					// endpoints. A pending password change takes precedence and
					// has already narrowed the path set above; gating again here
					// would leave that user unable to reach the change endpoint
					// and stuck with no way forward.
					if !user.ForcePasswordChange && mfaEnrollmentRequired(user) && !mfaEnrollPaths[r.URL.Path] {
						api.WriteError(w, http.StatusForbidden, "Two-factor enrollment required")
						return
					}

					next.ServeHTTP(w, r.WithContext(ctx))
					return
				}
			}
		}

		// Only try API key authentication if:
		// 1. There's no session cookie (or it's invalid)
		// 2. There are API key headers present
		// 3. API key validator is available
		if h.apiKeyValidator != nil {
			if apiKey := h.extractAPIKey(r); apiKey != "" {
				keyData, err := h.apiKeyValidator.ValidateAPIKey(r.Context(), apiKey)
				if err != nil && !errors.Is(err, ErrAPIKeyRejected) {
					writeAuthUnavailable(w, err)
					return
				}
				if err == nil {
					if !h.apiKeyAllowed(keyData.KeyID) {
						w.Header().Set("Retry-After", "1")
						api.WriteError(w, http.StatusTooManyRequests, "API key rate limit exceeded")
						return
					}
					// Create user context for API key authentication
					// A key granted tenant administration is a tenant admin, the
					// same as a person: the instance-wide checks read IsAdmin.
					user := &storage.User{
						Username:    fmt.Sprintf("apikey_%s", keyData.KeyID),
						DisplayName: fmt.Sprintf("API Key: %s", keyData.Name),
						IsAdmin:     keyData.TenantAdmin,
					}
					if keyData.TenantAdmin {
						h.logAuthEvent("apikey_tenant_admin", user.Username, clientIP(r), r.Method+" "+r.URL.Path)
					}

					ctx := context.WithValue(r.Context(), "user", user)
					ctx = context.WithValue(ctx, "auth_type", "api_key")
					ctx = context.WithValue(ctx, storage.AttributionUserKey, keyData.CreatedBy)
					ctx = context.WithValue(ctx, "api_key", keyData)

					// The key's role applies to the scope it was issued for. An
					// instance-wide key was issued for none, so it names the
					// fractal or prism it wants per request with the scope
					// header, and is admin on whichever it names.
					switch {
					case keyData.TenantAdmin:
						if hdr := r.Header.Get(ScopeHeader); hdr != "" && !ScopeHeaderExempt(r.URL.Path) {
							hdrFractal, hdrPrism, err := parseScopeHeader(hdr)
							if err != nil {
								writeScopeError(w, http.StatusBadRequest, "Malformed scope header")
								return
							}
							if hdrFractal == "" && hdrPrism == "" {
								ctx = fractals.WithNoScope(ctx)
							}
							ctx = context.WithValue(ctx, "selected_fractal", hdrFractal)
							ctx = context.WithValue(ctx, "selected_prism", hdrPrism)
						}
						ctx = context.WithValue(ctx, "fractal_role", "admin")
						ctx = context.WithValue(ctx, "prism_role", "admin")
					case keyData.PrismID != "":
						ctx = context.WithValue(ctx, "selected_prism", keyData.PrismID)
						ctx = context.WithValue(ctx, "prism_role", keyData.Role)
					default:
						ctx = context.WithValue(ctx, "selected_fractal", keyData.FractalID)
						ctx = context.WithValue(ctx, "fractal_role", keyData.Role)
					}

					// Update usage stats (async) - but only if validation succeeds
					go func() {
						if err := h.apiKeyValidator.UpdateLastUsed(context.Background(), keyData.KeyID); err != nil {
							// Log error but don't fail the request
							log.Printf("Warning: Failed to update API key usage for %s: %v", keyData.KeyID, err)
						}
					}()

					next.ServeHTTP(w, r.WithContext(ctx))
					return
				}
			}
		}

		// Both session and API key authentication failed
		api.WriteError(w, http.StatusUnauthorized, "Unauthorized")
	})
}

// HandleListUsers lists all users (admin only)
const (
	defaultUserPageSize = 100
	maxUserPageSize     = 500
)

func (h *AuthHandler) HandleListUsers(w http.ResponseWriter, r *http.Request) {
	users, err := h.pg.ListUsers(r.Context())
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to list users")
		return
	}

	// Convert to response format with role
	userList := make([]map[string]interface{}, len(users))
	for i, u := range users {
		role := "user"
		if u.IsAdmin {
			role = "admin"
		}
		userList[i] = map[string]interface{}{
			"username":         u.Username,
			"display_name":     u.DisplayName,
			"gravatar_color":   u.GravatarColor,
			"gravatar_initial": u.GravatarInitial,
			"role":             role,
			"created_at":       u.CreatedAt,
			"last_login":       u.LastLogin,
			"invite_pending":   u.InvitePending,
			"enabled":          u.Enabled,
			"auth_provider":    u.AuthProvider,
			"totp_enrolled":    u.TOTPEnrolled,
		}
	}

	limit, offset := api.PageParams(r, defaultUserPageSize, maxUserPageSize)
	window, page := api.Slice(userList, limit, offset)
	api.WritePage(w, window, page)
}

// HandleDeleteUser deletes a user (admin only)
func (h *AuthHandler) HandleDeleteUser(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	// Check if user is admin
	user := r.Context().Value("user").(*storage.User)

	// Get username from URL path
	username := r.URL.Query().Get("username")
	if username == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}

	// Prevent self-deletion
	if username == user.Username {
		api.WriteError(w, http.StatusBadRequest, "Cannot delete your own account")
		return
	}

	err := h.pg.DeleteUser(r.Context(), username)
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to delete user")
		return
	}

	// Invalidate all active sessions for the deleted user
	h.invalidateUserSessions(username)

	api.WriteJSON(w, http.StatusOK, Response{
		Success: true,
		Message: "User deleted successfully",
	})
}

// UpdateUserRequest carries the user fields an admin may change.
type UpdateUserRequest struct {
	DisplayName string `json:"display_name"`
	Role        string `json:"role"`
}

// HandleUpdateUser allows an admin to update a user's display name or role
func (h *AuthHandler) HandleUpdateUser(w http.ResponseWriter, r *http.Request) {
	user := r.Context().Value("user").(*storage.User)

	rawUsername := chi.URLParam(r, "username")
	if rawUsername == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}
	username, err := url.PathUnescape(rawUsername)
	if err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid username")
		return
	}

	var req UpdateUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if req.Role != "" && req.Role != "admin" && req.Role != "user" {
		api.WriteError(w, http.StatusBadRequest, "Role must be 'admin' or 'user'")
		return
	}

	// Prevent removing your own admin role
	if username == user.Username && req.Role == "user" {
		api.WriteError(w, http.StatusBadRequest, "Cannot remove your own admin role")
		return
	}

	if err := h.pg.UpdateUser(r.Context(), username, req.DisplayName, req.Role); err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to update user")
		return
	}

	api.WriteJSON(w, http.StatusOK, Response{Success: true, Message: "User updated successfully"})
}

// SetUserEnabledRequest enables or disables an account.
type SetUserEnabledRequest struct {
	Enabled bool `json:"enabled"`
}

// HandleSetUserEnabled allows an admin to enable or disable a user account.
// Disabling locks the user out of new logins and terminates active sessions.
func (h *AuthHandler) HandleSetUserEnabled(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	user := r.Context().Value("user").(*storage.User)

	rawUsername := chi.URLParam(r, "username")
	if rawUsername == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}
	username, err := url.PathUnescape(rawUsername)
	if err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid username")
		return
	}

	var req SetUserEnabledRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	// Prevent locking yourself out.
	if username == user.Username && !req.Enabled {
		api.WriteError(w, http.StatusBadRequest, "Cannot disable your own account")
		return
	}

	if err := h.pg.SetUserEnabled(r.Context(), username, req.Enabled); err != nil {
		api.WriteError(w, http.StatusInternalServerError, "Failed to update user")
		return
	}

	// Terminate active sessions so a disabled user is logged out immediately.
	if !req.Enabled {
		h.invalidateUserSessions(username)
	}

	msg := "User enabled successfully"
	if !req.Enabled {
		msg = "User disabled successfully"
	}
	api.WriteJSON(w, http.StatusOK, Response{Success: true, Message: msg})
}

// ============================
// Fractal Selection Methods
// ============================

// SetSelectedFractalInSession updates the selected fractal for a user's session, clearing any selected prism.
func (h *AuthHandler) SetSelectedFractalInSession(sessionID, fractalID string) error {
	return h.store.UpdateFractal(sessionID, fractalID)
}

// SetSelectedFractalInSessionFromRequest updates the selected fractal using the session cookie from the request.
func (h *AuthHandler) SetSelectedFractalInSessionFromRequest(r *http.Request, fractalID string) error {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil {
		return fmt.Errorf("no session found")
	}

	return h.SetSelectedFractalInSession(cookie.Value, fractalID)
}

// SetSelectedPrismInSession updates the selected prism for a user's session, clearing any selected fractal.
func (h *AuthHandler) SetSelectedPrismInSession(sessionID, prismID string) error {
	return h.store.UpdatePrism(sessionID, prismID)
}

// SetSelectedPrismInSessionFromRequest updates the selected prism using the session cookie from the request.
func (h *AuthHandler) SetSelectedPrismInSessionFromRequest(r *http.Request, prismID string) error {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil {
		return fmt.Errorf("no session found")
	}

	return h.SetSelectedPrismInSession(cookie.Value, prismID)
}

// ============================
// API Key Authentication Methods
// ============================

// ValidatedAPIKey represents an API key validated for authentication
type ValidatedAPIKey struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	KeyID       string `json:"key_id"`
	FractalID   string `json:"fractal_id,omitempty"`
	FractalName string `json:"fractal_name,omitempty"`
	PrismID     string `json:"prism_id,omitempty"`
	PrismName   string `json:"prism_name,omitempty"`
	CreatedBy   string `json:"created_by"`
	// Role is the key's RBAC role on its scope; TenantAdmin grants
	// instance-wide administration.
	Role        string `json:"role"`
	TenantAdmin bool   `json:"tenant_admin"`
	// ExpiresAt bounds the expiry of any key this key issues or updates.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// apiKeyLimiter throttles each key separately, so one runaway integration
// cannot crowd out the rest. The bucket is keyed by key id, never by IP: a key
// is the thing being limited, and it may be used from many hosts.
func (h *AuthHandler) apiKeyAllowed(keyID string) bool {
	limit := settings.Get().APIKeyRateLimit
	if limit <= 0 {
		return true
	}

	h.keyLimiterMu.Lock()
	// The limit is live-editable from the admin settings page, so re-rate the
	// limiter when it changes rather than caching the rate it started with.
	if h.keyLimiter == nil {
		h.keyLimiter = ingest.NewRateLimiter(float64(limit), limit)
	} else if h.keyLimiterRate != limit {
		h.keyLimiter.SetRate(float64(limit), limit)
	}
	h.keyLimiterRate = limit
	limiter := h.keyLimiter
	h.keyLimiterMu.Unlock()

	return limiter.Allow(keyID)
}

// extractAPIKey reads the API key from request headers only: a key in a query
// string would end up in access logs, proxies, and browser history.
func (h *AuthHandler) extractAPIKey(r *http.Request) string {
	// Check Authorization header: "Bearer bifract_..."
	if auth := r.Header.Get("Authorization"); auth != "" {
		if parts := strings.SplitN(auth, " ", 2); len(parts) == 2 && parts[0] == "Bearer" {
			if strings.HasPrefix(parts[1], "bifract_") {
				return parts[1]
			}
		}
	}

	// Check X-API-Key header
	if key := r.Header.Get("X-API-Key"); key != "" && strings.HasPrefix(key, "bifract_") {
		return key
	}

	return ""
}

// HandleMTLSStatus returns whether mTLS client cert generation is available.
func (h *AuthHandler) HandleMTLSStatus(w http.ResponseWriter, r *http.Request) {
	enabled := false
	if h.clientCADir != "" {
		caPath := filepath.Join(h.clientCADir, "ca.pem")
		keyPath := filepath.Join(h.clientCADir, "ca-key.pem")
		if _, err := os.Stat(caPath); err == nil {
			if _, err := os.Stat(keyPath); err == nil {
				enabled = true
			}
		}
	}

	api.WriteJSON(w, http.StatusOK, Response{Success: true, Data: map[string]bool{"mtls_enabled": enabled}})
}

// GenerateClientCertRequest carries the passphrase protecting the PKCS#12 bundle.
type GenerateClientCertRequest struct {
	Password string `json:"password"`
}

// HandleGenerateClientCert generates a PKCS#12 client certificate for a user
// and streams it as a download. Admin only.
func (h *AuthHandler) HandleGenerateClientCert(w http.ResponseWriter, r *http.Request) {
	rawUsername := chi.URLParam(r, "username")
	if rawUsername == "" {
		api.WriteError(w, http.StatusBadRequest, "Username is required")
		return
	}
	username, err := url.PathUnescape(rawUsername)
	if err != nil {
		api.WriteError(w, http.StatusBadRequest, "Invalid username")
		return
	}

	// Verify the target user exists
	_, err = h.pg.GetUser(r.Context(), username)
	if err != nil {
		api.WriteError(w, http.StatusNotFound, "User not found")
		return
	}

	if h.clientCADir == "" {
		api.WriteError(w, http.StatusBadRequest, "mTLS is not configured")
		return
	}

	caCertPEM, err := os.ReadFile(filepath.Join(h.clientCADir, "ca.pem"))
	if err != nil {
		log.Printf("[Auth] Failed to read CA cert: %v", err)
		api.WriteError(w, http.StatusInternalServerError, "mTLS CA not available")
		return
	}
	caKeyPEM, err := os.ReadFile(filepath.Join(h.clientCADir, "ca-key.pem"))
	if err != nil {
		log.Printf("[Auth] Failed to read CA key: %v", err)
		api.WriteError(w, http.StatusInternalServerError, "mTLS CA not available")
		return
	}

	// Parse password from request body
	var req GenerateClientCertRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Password == "" {
		api.WriteError(w, http.StatusBadRequest, "Password is required to protect the certificate")
		return
	}

	p12Data, err := setup.GenerateClientCertBytes(caCertPEM, caKeyPEM, username, req.Password)
	if err != nil {
		log.Printf("[Auth] Failed to generate client cert for %s: %v", username, err)
		api.WriteError(w, http.StatusInternalServerError, "Failed to generate certificate")
		return
	}

	w.Header().Set("Content-Type", "application/x-pkcs12")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.p12"`, username))
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(p12Data)))
	w.WriteHeader(http.StatusOK)
	w.Write(p12Data)
}
