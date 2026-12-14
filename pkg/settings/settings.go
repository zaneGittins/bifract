package settings

import (
	"bifract/pkg/api"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"bifract/pkg/clientip"
	"bifract/pkg/mfa"
	"bifract/pkg/pgnotify"
	"bifract/pkg/storage"
)

// TimestampField represents a timestamp field configuration
type TimestampField struct {
	Field  string `json:"field"`  // Field name to extract (e.g., "system_time")
	Format string `json:"format"` // Time format (e.g., "2006-01-02T15:04:05.0000000Z07:00")
}

// minAlertEvalIntervalSeconds floors the admin-configurable alert evaluation
// interval so a mistyped setting can't put the engine into a tight loop that
// hammers ClickHouse with every enabled alert's query every few seconds.
const minAlertEvalIntervalSeconds = 60

// Alert definition history. The cap is per alert and covers the current definition
// plus its predecessors, so 10 means the head plus nine earlier versions.
const (
	defaultAlertRevisionRetention = 10
	minAlertRevisionRetention     = 2
	maxAlertRevisionRetention     = 100
)

// Recall (archive search) knobs. Defaults live here and in pkg/archive
// (settings.go), which reads the same keys directly from the settings table so
// the workers stay decoupled from this package; keep the two in sync.
const (
	defaultRecallTimeoutSeconds = 900 // 15m -- archive scans over object storage are legitimately slow
	minRecallTimeoutSeconds     = 30  // floor so a mistype cannot make every recall fail instantly
	defaultRecallConcurrency    = 5
	maxRecallConcurrency        = 16 // ceiling: the search worker pool is sized to this
)

// Schema sweep cadence. This is the knob that trades ClickHouse load against how
// quickly a newly ingested field appears on the schema tab: the sweep is the only
// thing that measures field distribution, storage, and column capacity.
const (
	defaultAPIKeyRateLimit            = 100 // requests per second per key; 0 = uncapped
	defaultSchemaSweepIntervalMinutes = 15
	minSchemaSweepIntervalMinutes     = 5 // floor: each pass samples every fractal
)

// pgr() severity calibration. The single knob is a share of activity, not a score cutoff: an
// admin can answer "how much can my team triage" but not "what should lambda be", and a raw
// cutoff silently changes meaning every time the scoring model changes. The 0-1 cutoffs are
// derived from the deployment's own observed score distribution (see pkg/pgrcal), so the flagged
// share stays where the admin put it across model changes, fleet growth, and baseline maturity.
const (
	defaultPgrSensitivityPercent = 2.0  // flag the top 2% of edges as high
	minPgrSensitivityPercent     = 0.1  // floor: below this a graph flags essentially nothing
	maxPgrSensitivityPercent     = 50.0 // ceiling: past this "high" stops meaning anything
)

// Sign-in session lifetime. Fixed from sign in; there is no sliding renewal.
const (
	defaultSessionLifetimeHours = 24
	minSessionLifetimeHours     = 1
	maxSessionLifetimeHours     = 30 * 24
)

// Settings holds all Bifract configuration
type Settings struct {
	TimestampFields          []TimestampField `json:"timestamp_fields"`
	AlertTimeoutSeconds      int              `json:"alert_timeout_seconds"`
	QueryTimeoutSeconds      int              `json:"query_timeout_seconds"`
	AlertEvalIntervalSeconds int              `json:"alert_eval_interval_seconds"`
	// AlertRevisionRetention is how many definition revisions each alert keeps.
	AlertRevisionRetention int `json:"alert_revision_retention"`
	// Recall (archive search) knobs, live-editable from the admin settings page.
	RecallTimeoutSeconds int   `json:"recall_timeout_seconds"` // per-search wall clock; >= minRecallTimeoutSeconds
	RecallMaxBytesRead   int64 `json:"recall_max_bytes_read"`  // ClickHouse max_bytes_to_read guard; 0 = unlimited
	RecallConcurrency    int   `json:"recall_concurrency"`     // max concurrent recall searches; 1..maxRecallConcurrency
	// QueryCPUPercent is the share of each ClickHouse node's cores interactive user
	// searches may use, so one expensive search cannot starve ingestion. 0 = uncapped.
	QueryCPUPercent int `json:"query_cpu_percent"`
	// QueryMemoryPercent is the share of each ClickHouse node's memory budget any one
	// interactive search may use before it is failed. 0 = uncapped.
	QueryMemoryPercent int `json:"query_memory_percent"`
	// Recall (archive scan) shares, scheduled behind interactive search.
	RecallCPUPercent    int `json:"recall_cpu_percent"`
	RecallMemoryPercent int `json:"recall_memory_percent"`
	// SchemaSweepIntervalMinutes is how often the background schema measurement
	// runs. Nothing reads it on the request path; the schema tab renders whatever
	// the last sweep wrote.
	SchemaSweepIntervalMinutes int `json:"schema_sweep_interval_minutes"`
	// APIKeyRateLimit caps how fast one API key may call the API, so a runaway
	// integration cannot crowd out everyone else. Per key, not per IP. 0 = uncapped.
	APIKeyRateLimit int `json:"api_key_rate_limit"`
	// PgrSensitivityPercent is the share of pgr() edges that should render as high severity.
	// Medium derives from it; the 0-1 cutoffs are derived from observed scores, not set here.
	PgrSensitivityPercent float64 `json:"pgr_sensitivity_percent"`
	// RequireMFA makes every local account enroll a TOTP authenticator before it
	// can use the app. SSO accounts are exempt because the identity provider owns
	// their second factor, and API keys are unaffected: they are not interactive
	// logins and carry their own scoping and revocation.
	RequireMFA bool `json:"require_mfa"`
	// SessionLifetimeHours is how long a new sign-in session lasts.
	SessionLifetimeHours int `json:"session_lifetime_hours"`
	// DictionarySourcesAllowPrivate lets a lookup's source URL reach private and
	// loopback addresses, for a list hosted inside the deployment's own network.
	// Off by default so a source URL cannot be pointed at internal services.
	DictionarySourcesAllowPrivate bool `json:"dictionary_sources_allow_private"`
	// OutboundAllowPrivate lets webhooks and Git repositories (alert feeds and
	// instruction libraries) reach private and loopback addresses. Off by
	// default so a tenant admin cannot point them at internal services.
	OutboundAllowPrivate bool `json:"outbound_allow_private"`
	// TrustedProxyCIDRs lists the reverse proxies whose X-Forwarded-For and
	// X-Real-IP headers are believed when working out a client's address for
	// login and ingest rate limits and audit records. A request from any other
	// peer is keyed on the peer itself. Empty trusts no proxy.
	TrustedProxyCIDRs []string `json:"trusted_proxy_cidrs"`
	mu                sync.RWMutex
	pg                *storage.PostgresClient
}

// Keys of the egress settings, which are read per request through AllowPrivate.
const (
	DictionarySourcesAllowPrivateKey = "dictionary_sources_allow_private"
	OutboundAllowPrivateKey          = "outbound_allow_private"
)

// AllowPrivate reads an egress setting from Postgres rather than memory, so a
// change reaches every replica at once.
func AllowPrivate(ctx context.Context, pg *storage.PostgresClient, key string) bool {
	if pg == nil {
		return false
	}
	v, _ := pg.GetSetting(ctx, key)
	return v == "true"
}

// queryLimitsApplier applies changed search resource shares to ClickHouse (CREATE OR
// REPLACE WORKLOAD). Registered by the server at startup; nil in tools that only read
// settings, where the DDL has no meaning.
var queryLimitsApplier func(limits storage.WorkloadLimits) error

// RegisterQueryLimitsApplier wires the ClickHouse-side reconcile invoked when an admin
// changes a query resource share, so it takes effect without a restart.
func RegisterQueryLimitsApplier(fn func(limits storage.WorkloadLimits) error) {
	queryLimitsApplier = fn
}

// capabilityReporter reports what the ClickHouse server actually permits.
// Registered by the server at startup; nil in tools that only read settings.
var capabilityReporter func() storage.Capabilities

// RegisterCapabilityReporter wires the live capability set into the settings
// response, so the UI can say a control is unavailable and why.
//
// Capabilities are deliberately NOT a field on Settings: Settings is persisted to
// Postgres and capabilities are runtime state that must never be written back.
func RegisterCapabilityReporter(fn func() storage.Capabilities) {
	capabilityReporter = fn
}

// currentCapabilities returns the live capability set, or nil when unreported.
func currentCapabilities() storage.Capabilities {
	if capabilityReporter == nil {
		return nil
	}
	return capabilityReporter()
}

// ValidationError is a settings value an admin can correct, whose message is safe
// and useful to show them. Anything else from Update is an internal failure and
// stays generic.
type ValidationError struct{ msg string }

func (e ValidationError) Error() string { return e.msg }

func validationErrorf(format string, args ...interface{}) error {
	return ValidationError{msg: fmt.Sprintf(format, args...)}
}

// Global settings instance
var globalSettings *Settings

// Init loads settings from the database. If they cannot be read the defaults
// apply, so the process can start.
func Init(pg *storage.PostgresClient) error {
	s, err := load(pg)
	if err != nil {
		log.Printf("[Settings] Using defaults, could not read settings: %v", err)
		s = defaults()
	}
	s.pg = pg
	globalSettings = s
	if err := clientip.SetTrustedProxies(s.TrustedProxyCIDRs); err != nil {
		log.Printf("[Settings] Failed to apply trusted proxies: %v", err)
	}
	return nil
}

// Reload re-reads settings saved by another process. On a read error the
// current settings stay, rather than falling back to defaults.
func Reload() {
	if globalSettings == nil {
		return
	}
	s, err := load(globalSettings.pg)
	if err != nil {
		log.Printf("[Settings] Keeping current settings, reload failed: %v", err)
		return
	}
	globalSettings.mu.Lock()
	defer globalSettings.mu.Unlock()
	if err := globalSettings.assignLocked(s); err != nil {
		log.Printf("[Settings] Failed to apply trusted proxies: %v", err)
	}
}

// Watch reloads settings when any process saves them, and announces this
// process's own saves.
func Watch(b *pgnotify.Bus) {
	bus = b
	b.Subscribe(pgnotify.TopicSettings, Reload)
}

// bus announces saves to other processes; nil when not watching.
var bus *pgnotify.Bus

// defaults returns settings with nothing loaded.
func defaults() *Settings {
	// Default timestamp fields - system_time is checked first
	defaultTimestampFields := []TimestampField{
		{Field: "system_time", Format: "2006-01-02T15:04:05.999999999Z07:00"},
		{Field: "timestamp", Format: time.RFC3339Nano},
		{Field: "@timestamp", Format: time.RFC3339Nano},
		{Field: "time", Format: time.RFC3339Nano},
	}

	return &Settings{
		TimestampFields:            defaultTimestampFields,
		AlertTimeoutSeconds:        5,  // 5s default for alert queries
		QueryTimeoutSeconds:        60, // 60s default for search queries
		AlertEvalIntervalSeconds:   60, // 60s default between alert engine ticks
		AlertRevisionRetention:     defaultAlertRevisionRetention,
		RecallTimeoutSeconds:       defaultRecallTimeoutSeconds,
		RecallMaxBytesRead:         0, // unlimited by default (admin opts into a cap)
		RecallConcurrency:          defaultRecallConcurrency,
		QueryCPUPercent:            storage.DefaultQueryCPUPercent,
		QueryMemoryPercent:         storage.DefaultQueryMemoryPercent,
		RecallCPUPercent:           storage.DefaultRecallCPUPercent,
		RecallMemoryPercent:        storage.DefaultRecallMemoryPercent,
		SchemaSweepIntervalMinutes: defaultSchemaSweepIntervalMinutes,
		APIKeyRateLimit:            defaultAPIKeyRateLimit,
		PgrSensitivityPercent:      defaultPgrSensitivityPercent,
		SessionLifetimeHours:       defaultSessionLifetimeHours,
		TrustedProxyCIDRs:          append([]string(nil), clientip.DefaultTrustedProxies...),
	}
}

// load reads every setting in one statement over defaults. Unset or invalid
// values keep their default.
func load(pg *storage.PostgresClient) (*Settings, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := pg.GetAllSettings(ctx)
	if err != nil {
		return nil, err
	}
	s := defaults()

	// Load timestamp_fields setting
	if timestampFieldsJSON := rows["timestamp_fields"]; timestampFieldsJSON != "" {
		var fields []TimestampField
		if err := json.Unmarshal([]byte(timestampFieldsJSON), &fields); err == nil {
			s.TimestampFields = fields
		}
	}

	// Load alert_timeout_seconds
	if alertTimeout := rows["alert_timeout_seconds"]; alertTimeout != "" {
		if v, err := strconv.Atoi(alertTimeout); err == nil && v > 0 {
			s.AlertTimeoutSeconds = v
		}
	}

	// Load query_timeout_seconds (0 = unlimited)
	if queryTimeout := rows["query_timeout_seconds"]; queryTimeout != "" {
		if v, err := strconv.Atoi(queryTimeout); err == nil && v >= 0 {
			s.QueryTimeoutSeconds = v
		}
	}

	// Load alert_eval_interval_seconds
	if alertEvalInterval := rows["alert_eval_interval_seconds"]; alertEvalInterval != "" {
		if v, err := strconv.Atoi(alertEvalInterval); err == nil && v >= minAlertEvalIntervalSeconds {
			s.AlertEvalIntervalSeconds = v
		}
	}

	// Load recall_timeout_seconds
	if v := rows["recall_timeout_seconds"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= minRecallTimeoutSeconds {
			s.RecallTimeoutSeconds = n
		}
	}

	// Load recall_max_bytes_read (0 = unlimited)
	if v := rows["recall_max_bytes_read"]; v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			s.RecallMaxBytesRead = n
		}
	}

	// Load recall_concurrency
	if v := rows["recall_concurrency"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.RecallConcurrency = clampRecallConcurrency(n)
		}
	}

	// Load alert_revision_retention
	if v := rows["alert_revision_retention"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.AlertRevisionRetention = clampAlertRevisionRetention(n)
		}
	}

	// Load schema_sweep_interval_minutes
	if v := rows["schema_sweep_interval_minutes"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= minSchemaSweepIntervalMinutes {
			s.SchemaSweepIntervalMinutes = n
		}
	}

	// Load require_mfa
	if v := rows["require_mfa"]; v != "" {
		s.RequireMFA = v == "true"
	}

	if v := rows["session_lifetime_hours"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil && validSessionLifetime(n) {
			s.SessionLifetimeHours = n
		}
	}

	if v := rows[DictionarySourcesAllowPrivateKey]; v != "" {
		s.DictionarySourcesAllowPrivate = v == "true"
	}
	if v := rows[OutboundAllowPrivateKey]; v != "" {
		s.OutboundAllowPrivate = v == "true"
	}

	// Load trusted_proxy_cidrs. Stored as a JSON array; an empty array is a
	// deliberate "trust no proxy". A row that does not parse keeps the defaults
	// rather than silently trusting nothing or everything.
	if v := rows["trusted_proxy_cidrs"]; v != "" {
		var list []string
		if err := json.Unmarshal([]byte(v), &list); err != nil {
			log.Printf("[Settings] Ignoring unreadable trusted_proxy_cidrs: %v", err)
		} else if norm, err := clientip.Normalize(list); err != nil {
			log.Printf("[Settings] Ignoring invalid trusted_proxy_cidrs: %v", err)
		} else {
			s.TrustedProxyCIDRs = norm
		}
	}

	// Load api_key_rate_limit (0 = uncapped)
	if v := rows["api_key_rate_limit"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			s.APIKeyRateLimit = n
		}
	}

	// Load pgr_sensitivity_percent
	if v := rows["pgr_sensitivity_percent"]; v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			s.PgrSensitivityPercent = ClampPgrSensitivity(f)
		}
	}

	// Load query_cpu_percent (0 = uncapped)
	if v := rows["query_cpu_percent"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.QueryCPUPercent = storage.ClampQueryLimitPercent(n)
		}
	}

	// Load query_memory_percent (0 = uncapped)
	if v := rows["query_memory_percent"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.QueryMemoryPercent = storage.ClampQueryLimitPercent(n)
		}
	}

	// Load recall workload shares (0 = uncapped)
	if v := rows["recall_cpu_percent"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.RecallCPUPercent = storage.ClampQueryLimitPercent(n)
		}
	}
	if v := rows["recall_memory_percent"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			s.RecallMemoryPercent = storage.ClampQueryLimitPercent(n)
		}
	}

	return s, nil
}

// ClampPgrSensitivity bounds the pgr severity share. A zero value means "unset" (an older client
// omitting the field), which maps to the default rather than to "flag nothing".
func ClampPgrSensitivity(f float64) float64 {
	if f <= 0 {
		return defaultPgrSensitivityPercent
	}
	if f < minPgrSensitivityPercent {
		return minPgrSensitivityPercent
	}
	if f > maxPgrSensitivityPercent {
		return maxPgrSensitivityPercent
	}
	return f
}

// clampAlertRevisionRetention bounds how much alert history is kept. The floor keeps
// a rollback target available; the ceiling bounds unbounded growth across every alert.
func clampAlertRevisionRetention(n int) int {
	if n < minAlertRevisionRetention {
		return minAlertRevisionRetention
	}
	if n > maxAlertRevisionRetention {
		return maxAlertRevisionRetention
	}
	return n
}

// clampRecallConcurrency bounds the recall concurrency setting to [1, ceiling].
func clampRecallConcurrency(n int) int {
	if n < 1 {
		return 1
	}
	if n > maxRecallConcurrency {
		return maxRecallConcurrency
	}
	return n
}

func validSessionLifetime(hours int) bool {
	return hours >= minSessionLifetimeHours && hours <= maxSessionLifetimeHours
}

// SessionLifetime is how long a session started now lasts.
func SessionLifetime() time.Duration {
	hours := defaultSessionLifetimeHours
	if globalSettings != nil {
		globalSettings.mu.RLock()
		if validSessionLifetime(globalSettings.SessionLifetimeHours) {
			hours = globalSettings.SessionLifetimeHours
		}
		globalSettings.mu.RUnlock()
	}
	return time.Duration(hours) * time.Hour
}

// Get returns a copy of the current settings
func Get() Settings {
	if globalSettings == nil {
		return Settings{
			TimestampFields: []TimestampField{
				{Field: "system_time", Format: "2006-01-02T15:04:05.999999999Z07:00"},
				{Field: "timestamp", Format: time.RFC3339Nano},
				{Field: "@timestamp", Format: time.RFC3339Nano},
			},
			AlertTimeoutSeconds:        5,
			QueryTimeoutSeconds:        60,
			AlertEvalIntervalSeconds:   60,
			AlertRevisionRetention:     defaultAlertRevisionRetention,
			RecallTimeoutSeconds:       defaultRecallTimeoutSeconds,
			RecallMaxBytesRead:         0,
			APIKeyRateLimit:            defaultAPIKeyRateLimit,
			PgrSensitivityPercent:      defaultPgrSensitivityPercent,
			SessionLifetimeHours:       defaultSessionLifetimeHours,
			RecallConcurrency:          defaultRecallConcurrency,
			QueryCPUPercent:            storage.DefaultQueryCPUPercent,
			QueryMemoryPercent:         storage.DefaultQueryMemoryPercent,
			RecallCPUPercent:           storage.DefaultRecallCPUPercent,
			RecallMemoryPercent:        storage.DefaultRecallMemoryPercent,
			SchemaSweepIntervalMinutes: defaultSchemaSweepIntervalMinutes,
			TrustedProxyCIDRs:          append([]string(nil), clientip.DefaultTrustedProxies...),
		}
	}
	globalSettings.mu.RLock()
	defer globalSettings.mu.RUnlock()
	return Settings{
		APIKeyRateLimit:               globalSettings.APIKeyRateLimit,
		PgrSensitivityPercent:         globalSettings.PgrSensitivityPercent,
		RequireMFA:                    globalSettings.RequireMFA,
		SessionLifetimeHours:          globalSettings.SessionLifetimeHours,
		DictionarySourcesAllowPrivate: globalSettings.DictionarySourcesAllowPrivate,
		OutboundAllowPrivate:          globalSettings.OutboundAllowPrivate,
		TrustedProxyCIDRs:             append([]string{}, globalSettings.TrustedProxyCIDRs...),
		TimestampFields:               globalSettings.TimestampFields,
		AlertTimeoutSeconds:           globalSettings.AlertTimeoutSeconds,
		QueryTimeoutSeconds:           globalSettings.QueryTimeoutSeconds,
		AlertEvalIntervalSeconds:      globalSettings.AlertEvalIntervalSeconds,
		AlertRevisionRetention:        globalSettings.AlertRevisionRetention,
		RecallTimeoutSeconds:          globalSettings.RecallTimeoutSeconds,
		RecallMaxBytesRead:            globalSettings.RecallMaxBytesRead,
		RecallConcurrency:             globalSettings.RecallConcurrency,
		QueryCPUPercent:               globalSettings.QueryCPUPercent,
		QueryMemoryPercent:            globalSettings.QueryMemoryPercent,
		RecallCPUPercent:              globalSettings.RecallCPUPercent,
		RecallMemoryPercent:           globalSettings.RecallMemoryPercent,
		SchemaSweepIntervalMinutes:    globalSettings.SchemaSweepIntervalMinutes,
	}
}

// assignLocked copies every value from s and applies its trusted proxies, under
// the lock so the proxies in force always match the settings. The caller holds g.mu.
func (g *Settings) assignLocked(s *Settings) error {
	g.QueryCPUPercent = s.QueryCPUPercent
	g.QueryMemoryPercent = s.QueryMemoryPercent
	g.RecallCPUPercent = s.RecallCPUPercent
	g.RecallMemoryPercent = s.RecallMemoryPercent
	g.TimestampFields = s.TimestampFields
	g.AlertTimeoutSeconds = s.AlertTimeoutSeconds
	g.QueryTimeoutSeconds = s.QueryTimeoutSeconds
	g.AlertEvalIntervalSeconds = s.AlertEvalIntervalSeconds
	g.AlertRevisionRetention = s.AlertRevisionRetention
	g.APIKeyRateLimit = s.APIKeyRateLimit
	g.PgrSensitivityPercent = s.PgrSensitivityPercent
	g.RequireMFA = s.RequireMFA
	g.SessionLifetimeHours = s.SessionLifetimeHours
	g.DictionarySourcesAllowPrivate = s.DictionarySourcesAllowPrivate
	g.OutboundAllowPrivate = s.OutboundAllowPrivate
	g.TrustedProxyCIDRs = s.TrustedProxyCIDRs
	g.RecallTimeoutSeconds = s.RecallTimeoutSeconds
	g.RecallMaxBytesRead = s.RecallMaxBytesRead
	g.RecallConcurrency = s.RecallConcurrency
	g.SchemaSweepIntervalMinutes = s.SchemaSweepIntervalMinutes
	return clientip.SetTrustedProxies(s.TrustedProxyCIDRs)
}

// Update updates the global settings and persists to database
func Update(s *Settings) error {
	if globalSettings == nil {
		return nil
	}

	if s.AlertEvalIntervalSeconds < minAlertEvalIntervalSeconds {
		return validationErrorf("alert evaluation interval must be at least %d seconds", minAlertEvalIntervalSeconds)
	}
	if s.RecallTimeoutSeconds < minRecallTimeoutSeconds {
		return validationErrorf("Recall timeout must be at least %d seconds", minRecallTimeoutSeconds)
	}
	if s.RecallMaxBytesRead < 0 {
		return validationErrorf("Recall max bytes read cannot be negative (0 = unlimited)")
	}
	if s.APIKeyRateLimit < 0 {
		return validationErrorf("API key rate limit cannot be negative (0 means uncapped)")
	}
	// Without a pepper there is no key to encrypt TOTP secrets with, and storing
	// them in the clear would make the second factor worthless against anyone who
	// can read the database.
	if s.RequireMFA && !mfa.KeyAvailable() {
		return validationErrorf("Two-factor authentication needs BIFRACT_PASSWORD_PEPPER set so enrollment secrets can be encrypted at rest")
	}
	if !validSessionLifetime(s.SessionLifetimeHours) {
		return validationErrorf("Session length must be between %d hour and %d days", minSessionLifetimeHours, maxSessionLifetimeHours/24)
	}
	// nil is what a client that never sent the field leaves behind when it
	// decodes onto a zero value; only an explicit empty list trusts nobody.
	if s.TrustedProxyCIDRs == nil {
		s.TrustedProxyCIDRs = Get().TrustedProxyCIDRs
	}
	trustedProxies, err := clientip.Normalize(s.TrustedProxyCIDRs)
	if err != nil {
		return validationErrorf("Trusted proxies: %v", err)
	}
	s.TrustedProxyCIDRs = trustedProxies
	if s.SchemaSweepIntervalMinutes < minSchemaSweepIntervalMinutes {
		return validationErrorf("Schema measurement interval must be at least %d minutes", minSchemaSweepIntervalMinutes)
	}
	s.RecallConcurrency = clampRecallConcurrency(s.RecallConcurrency)
	s.AlertRevisionRetention = clampAlertRevisionRetention(s.AlertRevisionRetention)
	s.PgrSensitivityPercent = ClampPgrSensitivity(s.PgrSensitivityPercent)
	s.QueryCPUPercent = storage.ClampQueryLimitPercent(s.QueryCPUPercent)
	s.QueryMemoryPercent = storage.ClampQueryLimitPercent(s.QueryMemoryPercent)
	s.RecallCPUPercent = storage.ClampQueryLimitPercent(s.RecallCPUPercent)
	s.RecallMemoryPercent = storage.ClampQueryLimitPercent(s.RecallMemoryPercent)
	// Rejected rather than silently scaled: an admin who asks for more memory than
	// the node has should be told, not shown a number that is not what runs. The
	// headroom left over is what inserts, their MV cascade, and merges rely on.
	if total := s.QueryMemoryPercent + s.RecallMemoryPercent; total > storage.MaxCombinedQueryMemoryPercent {
		return validationErrorf("search and Recall memory shares total %d%%; they must total at most %d%% so merges and ingestion keep headroom",
			total, storage.MaxCombinedQueryMemoryPercent)
	}

	globalSettings.mu.Lock()
	err = globalSettings.assignLocked(s)
	// Unlocked before persisting: the ClickHouse workload DDL below can take seconds
	// on a cluster, and every search reads Get() under this lock.
	globalSettings.mu.Unlock()
	if err != nil {
		return err
	}

	// Persist to database. Other processes reload whatever was saved, even if a
	// later write fails.
	defer bus.Publish(pgnotify.TopicSettings)
	ctx := context.Background()

	// Save timestamp_fields as JSON
	timestampFieldsJSON, err := json.Marshal(s.TimestampFields)
	if err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "timestamp_fields", string(timestampFieldsJSON)); err != nil {
		return err
	}

	// Save alert_timeout_seconds
	if err := globalSettings.pg.SetSetting(ctx, "alert_timeout_seconds", fmt.Sprintf("%d", s.AlertTimeoutSeconds)); err != nil {
		return err
	}

	// Save query_timeout_seconds
	if err := globalSettings.pg.SetSetting(ctx, "query_timeout_seconds", fmt.Sprintf("%d", s.QueryTimeoutSeconds)); err != nil {
		return err
	}

	// Save alert_eval_interval_seconds
	if err := globalSettings.pg.SetSetting(ctx, "alert_eval_interval_seconds", fmt.Sprintf("%d", s.AlertEvalIntervalSeconds)); err != nil {
		return err
	}

	// Save recall knobs
	if err := globalSettings.pg.SetSetting(ctx, "recall_timeout_seconds", fmt.Sprintf("%d", s.RecallTimeoutSeconds)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "recall_max_bytes_read", fmt.Sprintf("%d", s.RecallMaxBytesRead)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "recall_concurrency", fmt.Sprintf("%d", s.RecallConcurrency)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "alert_revision_retention", fmt.Sprintf("%d", s.AlertRevisionRetention)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "pgr_sensitivity_percent", strconv.FormatFloat(s.PgrSensitivityPercent, 'f', -1, 64)); err != nil {
		return err
	}

	if err := globalSettings.pg.SetSetting(ctx, "api_key_rate_limit", fmt.Sprintf("%d", s.APIKeyRateLimit)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "require_mfa", fmt.Sprintf("%t", s.RequireMFA)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "session_lifetime_hours", strconv.Itoa(s.SessionLifetimeHours)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, DictionarySourcesAllowPrivateKey, fmt.Sprintf("%t", s.DictionarySourcesAllowPrivate)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, OutboundAllowPrivateKey, fmt.Sprintf("%t", s.OutboundAllowPrivate)); err != nil {
		return err
	}
	trustedProxiesJSON, err := json.Marshal(s.TrustedProxyCIDRs)
	if err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "trusted_proxy_cidrs", string(trustedProxiesJSON)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "schema_sweep_interval_minutes", fmt.Sprintf("%d", s.SchemaSweepIntervalMinutes)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "query_cpu_percent", fmt.Sprintf("%d", s.QueryCPUPercent)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "query_memory_percent", fmt.Sprintf("%d", s.QueryMemoryPercent)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "recall_cpu_percent", fmt.Sprintf("%d", s.RecallCPUPercent)); err != nil {
		return err
	}
	if err := globalSettings.pg.SetSetting(ctx, "recall_memory_percent", fmt.Sprintf("%d", s.RecallMemoryPercent)); err != nil {
		return err
	}

	// Apply the shares to ClickHouse. Unconditional rather than only on change, so
	// that re-saving repairs a startup reconcile that failed (ClickHouse briefly
	// unavailable), which an admin otherwise could not do from the UI at all. The
	// values are already persisted, so a failure here is reported and self-heals on
	// the next restart.
	if queryLimitsApplier != nil {
		if err := queryLimitsApplier(storage.WorkloadLimits{
			SearchCPUPercent:    s.QueryCPUPercent,
			SearchMemoryPercent: s.QueryMemoryPercent,
			RecallCPUPercent:    s.RecallCPUPercent,
			RecallMemoryPercent: s.RecallMemoryPercent,
		}); err != nil {
			return fmt.Errorf("search limits saved but not applied: %w", err)
		}
	}
	return nil
}

// Handler handles settings API requests
type Handler struct {
	pg *storage.PostgresClient
}

func NewHandler(pg *storage.PostgresClient) *Handler {
	return &Handler{pg: pg}
}

type SettingsResponse struct {
	Success  bool     `json:"success"`
	Settings Settings `json:"settings"`
	// Capabilities is a sibling of Settings, not part of it: a stored value stays
	// stored even when the server currently refuses to apply it, and the UI reads
	// this to say so rather than showing a share that is not in force.
	Capabilities storage.Capabilities `json:"capabilities,omitempty"`
	Error        string               `json:"error,omitempty"`
}

func (h *Handler) HandleGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	// Admin only - settings may contain sensitive configuration

	respondJSON(w, http.StatusOK, SettingsResponse{
		Success:      true,
		Settings:     Get(),
		Capabilities: currentCapabilities(),
	})
}

func (h *Handler) HandleUpdate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		api.WriteError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	// Only admins can update settings

	// Decode onto the current settings, not a zero value, so a partial POST (the
	// UI autosaves one control at a time) only changes the keys it sends and
	// leaves every other setting -- timestamp fields, the other recall knobs --
	// at its current value instead of resetting it.
	settings := Get()
	// Get() shares TimestampFields' backing array with the live global; a body
	// that includes timestamp_fields would make json reset+append into that shared
	// array in place, racing the ingest hot path that iterates Get().TimestampFields.
	// Copy it so the decode can only touch this goroutine's slice.
	settings.TimestampFields = append([]TimestampField(nil), settings.TimestampFields...)
	if err := json.NewDecoder(r.Body).Decode(&settings); err != nil {
		respondJSON(w, http.StatusBadRequest, SettingsResponse{
			Success: false,
			Error:   "Invalid JSON",
		})
		return
	}

	if err := Update(&settings); err != nil {
		var ve ValidationError
		if errors.As(err, &ve) {
			respondJSON(w, http.StatusBadRequest, SettingsResponse{Success: false, Error: ve.Error()})
			return
		}
		log.Printf("[Settings] save failed: %v", err)
		respondJSON(w, http.StatusInternalServerError, SettingsResponse{
			Success: false,
			Error:   "Failed to save settings",
		})
		return
	}

	respondJSON(w, http.StatusOK, SettingsResponse{
		Success:  true,
		Settings: Get(),
	})
}

func respondJSON(w http.ResponseWriter, status int, data interface{}) {
	api.WriteJSON(w, status, data)
}
