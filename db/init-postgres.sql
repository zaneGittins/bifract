-- Bifract PostgreSQL Initialization Script
-- Creates tables for user authentication and comments

-- Users table for authentication
CREATE TABLE IF NOT EXISTS users (
    username VARCHAR(50) PRIMARY KEY,
    password_hash VARCHAR(255),
    display_name VARCHAR(100),
    gravatar_color VARCHAR(7) NOT NULL,  -- Hex color: #3498db
    gravatar_initial VARCHAR(1) NOT NULL,  -- First letter of username
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_login TIMESTAMP,
    is_admin BOOLEAN DEFAULT FALSE,
    auth_provider VARCHAR(20) NOT NULL DEFAULT 'local',
    oidc_subject VARCHAR(255),
    force_password_change BOOLEAN NOT NULL DEFAULT FALSE,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    display_timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    totp_secret TEXT,
    totp_enrolled_at TIMESTAMP,
    totp_last_counter BIGINT NOT NULL DEFAULT 0
);

-- Ensure OIDC columns exist (handles case where table was created by container init without them)
ALTER TABLE users ADD COLUMN IF NOT EXISTS auth_provider VARCHAR(20) NOT NULL DEFAULT 'local';
ALTER TABLE users ADD COLUMN IF NOT EXISTS oidc_subject VARCHAR(255);

-- IANA zone the UI renders timestamps in for this user. Display only; all stored
-- data stays UTC.
ALTER TABLE users ADD COLUMN IF NOT EXISTS display_timezone VARCHAR(64) NOT NULL DEFAULT 'UTC';

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_oidc_subject ON users(oidc_subject) WHERE oidc_subject IS NOT NULL;

-- Comments table
CREATE TABLE IF NOT EXISTS comments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    log_id VARCHAR(64) NOT NULL,        -- Hash(timestamp + raw_log)
    log_timestamp TIMESTAMP NOT NULL,   -- Denormalized for faster queries
    text TEXT NOT NULL,                 -- Comment content
    author VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    tags TEXT[] DEFAULT '{}',           -- Array of tags: ['important', 'todo', 'resolved']
    query TEXT DEFAULT '',             -- BQL query active when comment was created
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Indexes for fast lookups
CREATE INDEX IF NOT EXISTS idx_comments_log_id ON comments(log_id);
CREATE INDEX IF NOT EXISTS idx_comments_author ON comments(author);
CREATE INDEX IF NOT EXISTS idx_comments_created_at ON comments(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_comments_log_timestamp ON comments(log_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_comments_tags ON comments USING GIN(tags);  -- GIN index for array searches

-- Function to generate random pastel color for gravatar
CREATE OR REPLACE FUNCTION random_pastel_color()
RETURNS VARCHAR(7) AS $$
DECLARE
    colors TEXT[] := ARRAY[
        '#9c6ade',  -- Bifract Purple
        '#6bcf7f',  -- Bifract Green
        '#5bbce4',  -- Sky Blue
        '#e07a8b',  -- Dusty Rose
        '#d4a054',  -- Amber
        '#ca6be0',  -- Orchid
        '#5bc4b5',  -- Teal
        '#e07a4f',  -- Burnt Sienna
        '#7a9de0',  -- Periwinkle
        '#b5c44f'   -- Chartreuse
    ];
BEGIN
    RETURN colors[floor(random() * array_length(colors, 1) + 1)];
END;
$$ LANGUAGE plpgsql;

-- Trigger function to set gravatar on user creation
CREATE OR REPLACE FUNCTION set_user_gravatar()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.gravatar_color IS NULL OR NEW.gravatar_color = '' THEN
        NEW.gravatar_color := random_pastel_color();
    END IF;
    IF NEW.gravatar_initial IS NULL OR NEW.gravatar_initial = '' THEN
        NEW.gravatar_initial := UPPER(SUBSTRING(NEW.username FROM 1 FOR 1));
    END IF;
    IF NEW.display_name IS NULL OR NEW.display_name = '' THEN
        NEW.display_name := NEW.username;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create trigger for user gravatar
DROP TRIGGER IF EXISTS user_gravatar_trigger ON users;
CREATE TRIGGER user_gravatar_trigger
    BEFORE INSERT ON users
    FOR EACH ROW
    EXECUTE FUNCTION set_user_gravatar();

-- Defensive ADD COLUMN for upgrades where table was created by older init scripts
ALTER TABLE users ADD COLUMN IF NOT EXISTS invite_token_hash VARCHAR(255);
ALTER TABLE users ADD COLUMN IF NOT EXISTS invite_expires_at TIMESTAMP;
ALTER TABLE users ADD COLUMN IF NOT EXISTS force_password_change BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE users ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT TRUE;

-- TOTP enrollment. The secret is encrypted with a key derived from the server
-- pepper, so a database dump alone is not a second factor bypass. totp_last_counter
-- is the highest time step already spent, which is what stops a code being
-- replayed inside its own window.
ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_secret TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_enrolled_at TIMESTAMP;
ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_last_counter BIGINT NOT NULL DEFAULT 0;

-- Single-use recovery codes, the way back in when a user loses their
-- authenticator. High entropy, so SHA-256 is sufficient and matches how invite
-- tokens are stored.
CREATE TABLE IF NOT EXISTS user_recovery_codes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    code_hash VARCHAR(64) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    used_at TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_user_recovery_codes_username ON user_recovery_codes(username);

-- Insert default admin user
-- Generated with: bcrypt.GenerateFromPassword([]byte("bifract"), 10)
INSERT INTO users (username, password_hash, display_name, gravatar_color, gravatar_initial, is_admin, force_password_change)
VALUES (
    'admin',
    '$2a$10$6qlugatnTUiTnVhThGK.l.g241wHWktjOAPykPJpHOh8RbxkApQvG',
    'Administrator',
    '#9c6ade',
    'A',
    TRUE,
    TRUE
)
ON CONFLICT (username) DO NOTHING;

-- Function to update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create trigger to auto-update updated_at on comments
DROP TRIGGER IF EXISTS update_comments_updated_at ON comments;
CREATE TRIGGER update_comments_updated_at
    BEFORE UPDATE ON comments
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Settings table
CREATE TABLE IF NOT EXISTS settings (
    key VARCHAR(100) PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- ============================
-- Alert System Tables
-- ============================

-- Alert definitions table
CREATE TABLE IF NOT EXISTS alerts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT,
    query_string TEXT NOT NULL,
    alert_type VARCHAR(50) NOT NULL DEFAULT 'event',
    enabled BOOLEAN DEFAULT true,
    throttle_time_seconds INTEGER DEFAULT 0,
    throttle_field VARCHAR(255),
    labels TEXT[] DEFAULT '{}',
    "references" TEXT[] DEFAULT '{}',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    updated_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_triggered TIMESTAMP,
    -- Query latency of the most recent evaluation, refreshed every cycle
    -- (not just on trigger) so the alerts list reflects health for alerts
    -- that never match.
    last_execution_time_ms INTEGER
);
-- Ensure columns exist (handles case where table was created by container init without them)
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS alert_type VARCHAR(50) NOT NULL DEFAULT 'event';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS updated_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS disabled_reason TEXT;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS labels TEXT[] DEFAULT '{}';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS "references" TEXT[] DEFAULT '{}';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS severity VARCHAR(20) NOT NULL DEFAULT 'medium';
-- The alert editor used to save 'info', which nothing ranks or filters on.
UPDATE alerts SET severity = 'informational' WHERE severity = 'info';
-- The UI renders severity into markup, so only the known values may be stored.
UPDATE alerts SET severity = 'medium'
    WHERE severity NOT IN ('critical', 'high', 'medium', 'low', 'informational');
ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_severity_check;
ALTER TABLE alerts ADD CONSTRAINT alerts_severity_check
    CHECK (severity IN ('critical', 'high', 'medium', 'low', 'informational'));
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS last_execution_time_ms INTEGER;
-- Ignore matches whose event time trails their arrival by more than this many
-- seconds (0 = off), so a backlog flush from a reconnected agent does not alert
-- on last week's activity.
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS max_event_lag_seconds INTEGER NOT NULL DEFAULT 0;

-- Alert definition history. Holds the last N revisions per alert (retention is a
-- live admin setting); enable/disable is deliberately not part of the content, so
-- bulk toggles and engine auto-disable cannot evict real edits.
CREATE TABLE IF NOT EXISTS alert_revisions (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_id     UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    revision     INTEGER NOT NULL,
    content      JSONB NOT NULL,
    content_hash CHAR(64) NOT NULL,
    summary      TEXT NOT NULL DEFAULT '',
    author       VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    author_label TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE (alert_id, revision)
);
CREATE INDEX IF NOT EXISTS idx_alert_revisions_alert ON alert_revisions(alert_id, revision DESC);

-- Sample events an alert should or should not match, run from the alert editor.
-- Events are stored normalized, so a test needs no normalizer and survives
-- normalizer changes. Not part of revision content: tests describe the definition
-- rather than being it.
CREATE TABLE IF NOT EXISTS alert_tests (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_id    UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    expectation VARCHAR(10) NOT NULL CHECK (expectation IN ('match', 'no_match')),
    events      JSONB NOT NULL,
    position    INTEGER NOT NULL DEFAULT 0,
    created_by  VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at  TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_alert_tests_alert ON alert_tests(alert_id, position);

-- Webhook actions table
CREATE TABLE IF NOT EXISTS webhook_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    url TEXT NOT NULL,
    method VARCHAR(10) DEFAULT 'POST',
    headers JSONB DEFAULT '{}',
    auth_type VARCHAR(20) DEFAULT 'none', -- 'none', 'bearer', 'basic'
    auth_config JSONB DEFAULT '{}',
    timeout_seconds INTEGER DEFAULT 30,
    retry_count INTEGER DEFAULT 3,
    include_alert_link BOOLEAN DEFAULT true,
    -- body_mode 'envelope' sends the built-in payload; 'template' renders body_template.
    body_mode VARCHAR(20) NOT NULL DEFAULT 'envelope' CHECK (body_mode IN ('envelope', 'template')),
    body_template TEXT NOT NULL DEFAULT '',
    content_type VARCHAR(100) NOT NULL DEFAULT '',
    enabled BOOLEAN DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE webhook_actions ADD COLUMN IF NOT EXISTS include_alert_link BOOLEAN DEFAULT true;
ALTER TABLE webhook_actions ADD COLUMN IF NOT EXISTS body_mode VARCHAR(20) NOT NULL DEFAULT 'envelope';
ALTER TABLE webhook_actions ADD COLUMN IF NOT EXISTS body_template TEXT NOT NULL DEFAULT '';
ALTER TABLE webhook_actions ADD COLUMN IF NOT EXISTS content_type VARCHAR(100) NOT NULL DEFAULT '';

-- Alert-to-webhook mapping
CREATE TABLE IF NOT EXISTS alert_webhook_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    webhook_id UUID NOT NULL REFERENCES webhook_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, webhook_id)
);

-- Alert execution log
CREATE TABLE IF NOT EXISTS alert_executions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    triggered_at TIMESTAMP NOT NULL DEFAULT NOW(),
    log_count INTEGER NOT NULL,
    throttled BOOLEAN DEFAULT false,
    throttle_key VARCHAR(255),
    execution_time_ms INTEGER,
    webhook_results JSONB DEFAULT '[]',
    fractal_results JSONB DEFAULT '[]'
);
-- log_count is every row the query matched; suppressed_count how many of those a
-- throttle withheld, so an execution can be partly delivered.
ALTER TABLE alert_executions ADD COLUMN IF NOT EXISTS suppressed_count INTEGER NOT NULL DEFAULT 0;

-- Open throttle windows, one row per (alert, suppression key). Held here rather
-- than in the engine's memory so a restart or a change of evaluation leader does
-- not release every window at once. Expired rows are deleted by the engine's
-- hourly retention pass.
CREATE TABLE IF NOT EXISTS alert_throttles (
    alert_id     UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    throttle_key VARCHAR(255) NOT NULL,
    expires_at   TIMESTAMP NOT NULL,
    PRIMARY KEY (alert_id, throttle_key)
);
CREATE INDEX IF NOT EXISTS idx_alert_throttles_expires ON alert_throttles(expires_at);

-- Indexes for alert system
CREATE INDEX IF NOT EXISTS idx_alerts_enabled ON alerts(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_alerts_created_by ON alerts(created_by);
CREATE INDEX IF NOT EXISTS idx_alerts_name ON alerts(name);
CREATE INDEX IF NOT EXISTS idx_alerts_labels ON alerts USING GIN(labels);
CREATE INDEX IF NOT EXISTS idx_webhook_actions_enabled ON webhook_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_webhook_actions_created_by ON webhook_actions(created_by);
CREATE INDEX IF NOT EXISTS idx_webhook_actions_name ON webhook_actions(name);
CREATE INDEX IF NOT EXISTS idx_alert_executions_alert_id ON alert_executions(alert_id);
CREATE INDEX IF NOT EXISTS idx_alert_executions_triggered_at ON alert_executions(triggered_at DESC);

-- System metrics time-series: persisted health samples (CPU%, alert evaluation
-- latency) shown on the System -> Overview/Alerts tabs. Stored in Postgres
-- rather than ClickHouse on purpose: this is health data ABOUT ClickHouse, so it
-- must stay readable when ClickHouse is degraded or restarting, and must not be
-- subject to ClickHouse's own metric-log TTL. Generic (metric, node, fractal_id)
-- shape so new series can be added without schema changes. Retention is enforced
-- by the app (default 30 days, BIFRACT_METRICS_RETENTION_DAYS) via periodic DELETE.
CREATE TABLE IF NOT EXISTS system_metrics (
    ts         TIMESTAMPTZ      NOT NULL,
    metric     TEXT             NOT NULL,
    node       TEXT             NOT NULL DEFAULT '',
    fractal_id TEXT             NOT NULL DEFAULT '',
    value      DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_system_metrics_metric_ts ON system_metrics (metric, ts);

-- Each writing process's committed-through point: every row it stamped before
-- watermark is visible in ClickHouse. Alerts and model state never read past the
-- oldest. heartbeat_at is Postgres time so staleness ignores pod clock skew.
CREATE TABLE IF NOT EXISTS ingest_watermarks (
    node_id      TEXT        PRIMARY KEY,
    watermark    TIMESTAMPTZ NOT NULL,
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Triggers for updated_at on alert tables
DROP TRIGGER IF EXISTS update_alerts_updated_at ON alerts;
CREATE TRIGGER update_alerts_updated_at BEFORE UPDATE ON alerts
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_webhook_actions_updated_at ON webhook_actions;
CREATE TRIGGER update_webhook_actions_updated_at BEFORE UPDATE ON webhook_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Fractal System Tables (v1.0.0)
-- ============================

-- Fractals table for multi-tenant isolation (must be created before fractal_actions)
CREATE TABLE IF NOT EXISTS fractals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    description TEXT,
    is_default BOOLEAN DEFAULT FALSE,
    is_system BOOLEAN DEFAULT FALSE,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),

    -- Cached statistics (updated by background jobs)
    log_count BIGINT DEFAULT 0,
    size_bytes BIGINT DEFAULT 0,
    earliest_log TIMESTAMP,
    latest_log TIMESTAMP,

    -- Restore provenance (set for fractals created as a restore target)
    restored_from_fractal_id UUID REFERENCES fractals(id) ON DELETE SET NULL,
    restored_from_ts TIMESTAMPTZ,
    restored_to_ts TIMESTAMPTZ
);

-- Ensure only one default fractal exists
CREATE UNIQUE INDEX IF NOT EXISTS idx_fractals_default_unique ON fractals(is_default) WHERE is_default = true;

-- Performance fractals
CREATE INDEX IF NOT EXISTS idx_fractals_name ON fractals(name);
CREATE INDEX IF NOT EXISTS idx_fractals_created_by ON fractals(created_by);
CREATE INDEX IF NOT EXISTS idx_fractals_created_at ON fractals(created_at DESC);

-- Ensure is_system column exists before seeding (handles existing installs)
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS is_system BOOLEAN NOT NULL DEFAULT FALSE;

-- Retention period in days (NULL = unlimited)
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS retention_days INTEGER DEFAULT NULL;

-- Iceberg archive retention in days (NULL = keep forever). Independent of
-- retention_days: the archive is a separate copy with its own lifecycle. The
-- maintain pass drops whole ingest_date partitions past this age; storage is
-- reclaimed once the snapshots referencing them expire.
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS archive_retention_days INTEGER DEFAULT NULL;

-- Disk quota (NULL = no limit)
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS disk_quota_bytes BIGINT DEFAULT NULL;
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS disk_quota_action VARCHAR(10) DEFAULT 'reject';

-- Restore provenance: set when a fractal is created as a restore target, so the
-- UI can show it was restored from another fractal's archive over a given window.
-- ON DELETE SET NULL keeps the workspace when its source fractal is deleted.
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS restored_from_fractal_id UUID REFERENCES fractals(id) ON DELETE SET NULL;
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS restored_from_ts TIMESTAMPTZ;
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS restored_to_ts   TIMESTAMPTZ;

-- The time range the query page opens on for this fractal, such as a dataset's span.
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS default_range_start TIMESTAMPTZ;
ALTER TABLE fractals ADD COLUMN IF NOT EXISTS default_range_end   TIMESTAMPTZ;

-- Insert default fractal (will be used for existing data migration)
INSERT INTO fractals (name, description, is_default, created_by)
VALUES ('default', 'Default fractal for all logs', true, 'admin')
ON CONFLICT (name) DO NOTHING;

-- Insert system fractals (non-deletable)
INSERT INTO fractals (name, description, is_system, created_by) VALUES
  ('audit',  'Audit log of all queries and user activity', true, 'admin'),
  ('system', 'System-level logs', true, 'admin'),
  ('alerts', 'Alert trigger logs from all fractals', true, 'admin')
ON CONFLICT (name) DO NOTHING;

-- Add trigger for fractals updated_at
DROP TRIGGER IF EXISTS update_fractals_updated_at ON fractals;
CREATE TRIGGER update_fractals_updated_at BEFORE UPDATE ON fractals
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- RBAC: Groups & Fractal Permissions
-- ============================

-- Groups for organizing users (tenant-level)
CREATE TABLE IF NOT EXISTS groups (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_groups_name ON groups(name);
CREATE INDEX IF NOT EXISTS idx_groups_created_by ON groups(created_by);

DROP TRIGGER IF EXISTS update_groups_updated_at ON groups;
CREATE TRIGGER update_groups_updated_at BEFORE UPDATE ON groups
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Group membership (many-to-many)
CREATE TABLE IF NOT EXISTS group_members (
    group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    added_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    added_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, username)
);

CREATE INDEX IF NOT EXISTS idx_group_members_username ON group_members(username);
CREATE INDEX IF NOT EXISTS idx_group_members_group_id ON group_members(group_id);

-- Per-fractal permissions for users and groups
-- Exactly one of username/group_id must be set (enforced by CHECK constraint)
CREATE TABLE IF NOT EXISTS fractal_permissions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    username VARCHAR(50) REFERENCES users(username) ON DELETE CASCADE,
    group_id UUID REFERENCES groups(id) ON DELETE CASCADE,
    role VARCHAR(20) NOT NULL CHECK (role IN ('viewer', 'analyst', 'admin')),
    granted_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT exactly_one_grantee CHECK (
        (username IS NOT NULL AND group_id IS NULL) OR
        (username IS NULL AND group_id IS NOT NULL)
    ),
    UNIQUE(fractal_id, username),
    UNIQUE(fractal_id, group_id)
);

CREATE INDEX IF NOT EXISTS idx_fractal_permissions_fractal_id ON fractal_permissions(fractal_id);
CREATE INDEX IF NOT EXISTS idx_fractal_permissions_username ON fractal_permissions(username) WHERE username IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_fractal_permissions_group_id ON fractal_permissions(group_id) WHERE group_id IS NOT NULL;

DROP TRIGGER IF EXISTS update_fractal_permissions_updated_at ON fractal_permissions;
CREATE TRIGGER update_fractal_permissions_updated_at BEFORE UPDATE ON fractal_permissions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Alert Actions Extension: Fractal Actions
-- ============================

-- Fractal actions table for "send to fractal" action type
CREATE TABLE IF NOT EXISTS fractal_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT,

    -- Target fractal configuration
    target_fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,

    -- Log transformation options
    preserve_timestamp BOOLEAN DEFAULT true,
    add_alert_context BOOLEAN DEFAULT true,  -- Add alert name/context to logs
    field_mappings JSONB DEFAULT '{}',      -- Optional field transformations

    -- Filtering options
    max_logs_per_trigger INTEGER DEFAULT 1000,  -- Limit logs sent per trigger

    -- Status and metadata
    enabled BOOLEAN DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Alert-to-fractal-action mapping (junction table)
CREATE TABLE IF NOT EXISTS alert_fractal_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    fractal_action_id UUID NOT NULL REFERENCES fractal_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, fractal_action_id)
);

-- Performance indexes for fractal actions
CREATE INDEX IF NOT EXISTS idx_fractal_actions_enabled ON fractal_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_fractal_actions_target_fractal ON fractal_actions(target_fractal_id);
CREATE INDEX IF NOT EXISTS idx_fractal_actions_created_by ON fractal_actions(created_by);
CREATE INDEX IF NOT EXISTS idx_fractal_actions_name ON fractal_actions(name);
CREATE INDEX IF NOT EXISTS idx_alert_fractal_actions_alert ON alert_fractal_actions(alert_id);
CREATE INDEX IF NOT EXISTS idx_alert_fractal_actions_fractal ON alert_fractal_actions(fractal_action_id);

-- Updated_at trigger for fractal actions
DROP TRIGGER IF EXISTS update_fractal_actions_updated_at ON fractal_actions;
CREATE TRIGGER update_fractal_actions_updated_at BEFORE UPDATE ON fractal_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Insert default settings
INSERT INTO settings (key, value) VALUES ('alert_timeout_seconds', '5')
ON CONFLICT (key) DO NOTHING;
INSERT INTO settings (key, value) VALUES ('query_timeout_seconds', '60')
ON CONFLICT (key) DO NOTHING;
-- Shared Links (public no-auth dashboard access) default OFF: it is opt-in per install.
INSERT INTO settings (key, value) VALUES ('shared_links_enabled', 'false')
ON CONFLICT (key) DO NOTHING;

-- ============================
-- Dictionary System Tables
-- ============================

-- Dictionaries table (per-fractal lookup files backed by ClickHouse dictionaries)
CREATE TABLE IF NOT EXISTS dictionaries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT DEFAULT '',
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    key_column VARCHAR(255) NOT NULL DEFAULT 'key',
    columns JSONB NOT NULL DEFAULT '[]',  -- Array of {name, type} objects
    row_count BIGINT DEFAULT 0,
    is_global BOOLEAN NOT NULL DEFAULT false,
    case_insensitive_keys BOOLEAN NOT NULL DEFAULT false,
    kind VARCHAR(16) NOT NULL DEFAULT 'value',
    source JSONB,
    source_status JSONB,
    pattern_prefilter BOOLEAN NOT NULL DEFAULT false,
    pattern_rev BIGINT NOT NULL DEFAULT 0,
    pattern_prefilter_keys JSONB NOT NULL DEFAULT '[]',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(fractal_id, name)
);

ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS case_insensitive_keys BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS kind VARCHAR(16) NOT NULL DEFAULT 'value';
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS source JSONB;
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS source_status JSONB;
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS pattern_prefilter BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS pattern_rev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS pattern_prefilter_keys JSONB NOT NULL DEFAULT '[]';

CREATE INDEX IF NOT EXISTS idx_dictionaries_fractal_id ON dictionaries(fractal_id);
CREATE INDEX IF NOT EXISTS idx_dictionaries_name ON dictionaries(name);
CREATE INDEX IF NOT EXISTS idx_dictionaries_created_by ON dictionaries(created_by);

DROP TRIGGER IF EXISTS update_dictionaries_updated_at ON dictionaries;
CREATE TRIGGER update_dictionaries_updated_at BEFORE UPDATE ON dictionaries
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Dictionary actions for alerts (populate a dictionary from alert results)
CREATE TABLE IF NOT EXISTS dictionary_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    dictionary_name VARCHAR(255) NOT NULL DEFAULT '',  -- Target dictionary name (auto-created if missing)
    max_logs_per_trigger INTEGER DEFAULT 1000,
    enabled BOOLEAN DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Migrate legacy columns: copy dictionary name from dictionaries table, then drop old columns
ALTER TABLE dictionary_actions ADD COLUMN IF NOT EXISTS dictionary_name VARCHAR(255) NOT NULL DEFAULT '';
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='dictionary_actions' AND column_name='dictionary_id') THEN
    UPDATE dictionary_actions SET dictionary_name = d.name FROM dictionaries d WHERE dictionary_actions.dictionary_id = d.id AND dictionary_actions.dictionary_name = '';
  END IF;
END $$;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS dictionary_id;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS key_field;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS field_mappings;

CREATE TABLE IF NOT EXISTS alert_dictionary_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    dictionary_action_id UUID NOT NULL REFERENCES dictionary_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, dictionary_action_id)
);

CREATE INDEX IF NOT EXISTS idx_dictionary_actions_enabled ON dictionary_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_alert_dictionary_actions_alert ON alert_dictionary_actions(alert_id);

DROP TRIGGER IF EXISTS update_dictionary_actions_updated_at ON dictionary_actions;
CREATE TRIGGER update_dictionary_actions_updated_at BEFORE UPDATE ON dictionary_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Email actions for alerts (send email via SMTP when alert fires)
CREATE TABLE IF NOT EXISTS email_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    recipients TEXT[] NOT NULL DEFAULT '{}',
    subject_template TEXT NOT NULL DEFAULT '',
    body_template TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alert_email_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    email_action_id UUID NOT NULL REFERENCES email_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, email_action_id)
);

ALTER TABLE alert_executions ADD COLUMN IF NOT EXISTS email_results JSONB DEFAULT '[]';

CREATE INDEX IF NOT EXISTS idx_email_actions_enabled ON email_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_email_actions_created_by ON email_actions(created_by);
CREATE INDEX IF NOT EXISTS idx_email_actions_name ON email_actions(name);
CREATE INDEX IF NOT EXISTS idx_alert_email_actions_alert ON alert_email_actions(alert_id);
CREATE INDEX IF NOT EXISTS idx_alert_email_actions_action ON alert_email_actions(email_action_id);

DROP TRIGGER IF EXISTS update_email_actions_updated_at ON email_actions;
CREATE TRIGGER update_email_actions_updated_at BEFORE UPDATE ON email_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Add fractal_id foreign keys to existing tables.
-- NOTE: The previous version of this section backfilled rows with fractal_id IS NULL
-- to the default fractal on every startup. After prism support was added, that backfill
-- became actively harmful: it clobbered prism-scoped rows (which legitimately have
-- fractal_id=NULL, prism_id=X) by setting fractal_id=default on them, making them
-- visible in BOTH scopes. Never re-introduce it. The scope CHECK constraints added
-- further below now enforce exactly-one-of at the DB layer.
ALTER TABLE comments         ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE alerts           ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE alert_executions ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;

-- Add performance indexes for fractal_id foreign keys
CREATE INDEX IF NOT EXISTS idx_comments_fractal_id ON comments(fractal_id);
CREATE INDEX IF NOT EXISTS idx_alerts_fractal_id ON alerts(fractal_id);
CREATE INDEX IF NOT EXISTS idx_alert_executions_fractal_id ON alert_executions(fractal_id);


-- ============================
-- API Keys System Tables
-- ============================

-- API keys table for programmatic access
CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT,

    -- Key authentication (store hash, never plaintext)
    key_id VARCHAR(32) NOT NULL UNIQUE,         -- Public identifier (first 8 chars)
    key_hash VARCHAR(255) NOT NULL UNIQUE,      -- SHA-256 hash of full key

    -- Index and user relationships
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,

    -- Expiration and status
    expires_at TIMESTAMP,                       -- NULL = never expires
    is_active BOOLEAN DEFAULT true,

    -- Authorization: the same RBAC role a person holds on this scope, plus an
    -- explicit instance-wide grant. permissions is the superseded boolean model,
    -- kept so an older install's data survives the upgrade; nothing reads it.
    role VARCHAR(20) NOT NULL DEFAULT 'viewer',
    tenant_admin BOOLEAN NOT NULL DEFAULT false,
    permissions JSONB DEFAULT '{"query": true, "comment": true, "alert_manage": false}',

    -- Metadata
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMP,
    usage_count INTEGER DEFAULT 0
);

-- Performance fractals for API keys
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS role VARCHAR(20) NOT NULL DEFAULT 'viewer';
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS tenant_admin BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX IF NOT EXISTS idx_api_keys_key_id ON api_keys(key_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_key_hash ON api_keys(key_hash);
CREATE INDEX IF NOT EXISTS idx_api_keys_fractal_id ON api_keys(fractal_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_created_by ON api_keys(created_by);
CREATE INDEX IF NOT EXISTS idx_api_keys_expires_at ON api_keys(expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_api_keys_active ON api_keys(is_active) WHERE is_active = true;

-- Auto-update trigger for API keys
DROP TRIGGER IF EXISTS update_api_keys_updated_at ON api_keys;
CREATE TRIGGER update_api_keys_updated_at BEFORE UPDATE ON api_keys
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Notebooks System Tables
-- ============================

CREATE TABLE IF NOT EXISTS notebooks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    time_range_type VARCHAR(20) NOT NULL,
    time_range_start TIMESTAMP,
    time_range_end TIMESTAMP,
    max_results_per_section INTEGER DEFAULT 1000,
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    variables JSONB DEFAULT '[]',
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS variables JSONB DEFAULT '[]';
-- Zone for calendar-aligned buckets; see migration 063.
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS timezone VARCHAR(64) NOT NULL DEFAULT 'UTC';
-- Link to the case this investigation belongs to elsewhere; see migration 067.
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS external_ref_url   TEXT;
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS external_ref_label VARCHAR(120);
-- Frozen as the record of an investigation; see migration 068.
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS locked_at TIMESTAMP;
ALTER TABLE notebooks ADD COLUMN IF NOT EXISTS locked_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL;

CREATE TABLE IF NOT EXISTS notebook_sections (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    notebook_id UUID NOT NULL REFERENCES notebooks(id) ON DELETE CASCADE,
    section_type VARCHAR(20) NOT NULL CHECK (section_type IN ('markdown', 'query', 'ai_summary', 'comment_context', 'ai_attack_chain')),
    title VARCHAR(255),
    content TEXT NOT NULL,
    rendered_content TEXT,
    order_index INTEGER NOT NULL,
    last_executed_at TIMESTAMP,
    last_results JSONB,
    chart_type VARCHAR(50),
    chart_config JSONB,
    tags TEXT[] DEFAULT '{}',
    event_time TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE notebook_sections ADD COLUMN IF NOT EXISTS tags TEXT[] DEFAULT '{}';
-- When the section's subject happened, in UTC; see migration 064.
ALTER TABLE notebook_sections ADD COLUMN IF NOT EXISTS event_time TIMESTAMP;
-- Evidence sections point at the comment they show rather than a copy of it; see migration 066.
ALTER TABLE notebook_sections ADD COLUMN IF NOT EXISTS comment_id UUID REFERENCES comments(id) ON DELETE CASCADE;

-- Allow ai_summary and comment_context section types (for upgrades where table already exists with old constraint)
ALTER TABLE notebook_sections DROP CONSTRAINT IF EXISTS notebook_sections_section_type_check;
ALTER TABLE notebook_sections ADD CONSTRAINT notebook_sections_section_type_check
    CHECK (section_type IN ('markdown', 'query', 'ai_summary', 'comment_context', 'ai_attack_chain'));

-- Enforce at most one ai_summary section per notebook
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_ai_summary_per_notebook
    ON notebook_sections (notebook_id) WHERE section_type = 'ai_summary';

CREATE TABLE IF NOT EXISTS notebook_presence (
    notebook_id UUID NOT NULL REFERENCES notebooks(id) ON DELETE CASCADE,
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    last_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (notebook_id, username)
);

-- The notebook the rail captures into, per user and per scope; see migration 066.
CREATE TABLE IF NOT EXISTS user_active_notebooks (
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    scope_key VARCHAR(64) NOT NULL,
    notebook_id UUID NOT NULL REFERENCES notebooks(id) ON DELETE CASCADE,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (username, scope_key)
);

CREATE INDEX IF NOT EXISTS idx_user_active_notebooks_notebook ON user_active_notebooks(notebook_id);

CREATE INDEX IF NOT EXISTS idx_notebooks_fractal_id ON notebooks(fractal_id);
CREATE INDEX IF NOT EXISTS idx_notebooks_created_by ON notebooks(created_by);
CREATE INDEX IF NOT EXISTS idx_notebooks_created_at ON notebooks(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_notebooks_name ON notebooks(name);

CREATE INDEX IF NOT EXISTS idx_notebook_sections_notebook_id ON notebook_sections(notebook_id);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_order ON notebook_sections(notebook_id, order_index);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_type ON notebook_sections(section_type);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_created_at ON notebook_sections(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_tags ON notebook_sections USING GIN (tags);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_event_time ON notebook_sections(notebook_id, event_time);
CREATE INDEX IF NOT EXISTS idx_notebook_sections_comment_id ON notebook_sections(comment_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_notebook_sections_comment_unique
    ON notebook_sections(notebook_id, comment_id) WHERE comment_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_notebook_presence_notebook_id ON notebook_presence(notebook_id);
CREATE INDEX IF NOT EXISTS idx_notebook_presence_last_seen ON notebook_presence(last_seen_at DESC);

DROP TRIGGER IF EXISTS update_notebooks_updated_at ON notebooks;
CREATE TRIGGER update_notebooks_updated_at BEFORE UPDATE ON notebooks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_notebook_sections_updated_at ON notebook_sections;
CREATE TRIGGER update_notebook_sections_updated_at BEFORE UPDATE ON notebook_sections
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Dashboards System Tables
-- ============================

CREATE TABLE IF NOT EXISTS dashboards (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    time_range_type VARCHAR(20) NOT NULL DEFAULT 'last1h',
    time_range_start TIMESTAMP,
    time_range_end TIMESTAMP,
    refresh_interval INTEGER NOT NULL DEFAULT 0,
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    variables JSONB DEFAULT '[]',
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE dashboards ADD COLUMN IF NOT EXISTS variables JSONB DEFAULT '[]';
-- Server-side auto-refresh cadence (seconds): 0 = off/manual, -1 = auto (derived from time range).
ALTER TABLE dashboards ADD COLUMN IF NOT EXISTS refresh_interval INTEGER NOT NULL DEFAULT 0;
-- IANA zone that time buckets snap to. Belongs to the dashboard, not the
-- viewer: widget results are one cached blob shared by everyone who opens it.
ALTER TABLE dashboards ADD COLUMN IF NOT EXISTS timezone VARCHAR(64) NOT NULL DEFAULT 'UTC';
-- Widget layout units: 1 = legacy 12-col x 130px (scaled on read), 2 = 24-col x 26px pitch.
ALTER TABLE dashboards ADD COLUMN IF NOT EXISTS grid_version SMALLINT NOT NULL DEFAULT 1;
ALTER TABLE dashboards ALTER COLUMN grid_version SET DEFAULT 2;

CREATE TABLE IF NOT EXISTS dashboard_widgets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dashboard_id UUID NOT NULL REFERENCES dashboards(id) ON DELETE CASCADE,
    title VARCHAR(255),
    query_content TEXT NOT NULL DEFAULT '',
    chart_type VARCHAR(50) DEFAULT 'table',
    chart_config JSONB,
    pos_x INTEGER NOT NULL DEFAULT 0,
    pos_y INTEGER NOT NULL DEFAULT 0,
    width INTEGER NOT NULL DEFAULT 6,
    height INTEGER NOT NULL DEFAULT 4,
    last_executed_at TIMESTAMP,
    last_results JSONB,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dashboards_fractal_id ON dashboards(fractal_id);
CREATE INDEX IF NOT EXISTS idx_dashboards_created_by ON dashboards(created_by);
CREATE INDEX IF NOT EXISTS idx_dashboards_created_at ON dashboards(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_dashboard_widgets_dashboard_id ON dashboard_widgets(dashboard_id);
CREATE INDEX IF NOT EXISTS idx_dashboard_widgets_created_at ON dashboard_widgets(created_at DESC);

DROP TRIGGER IF EXISTS update_dashboards_updated_at ON dashboards;
CREATE TRIGGER update_dashboards_updated_at BEFORE UPDATE ON dashboards
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_dashboard_widgets_updated_at ON dashboard_widgets;
CREATE TRIGGER update_dashboard_widgets_updated_at BEFORE UPDATE ON dashboard_widgets
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Shared Links: public, no-auth, read-only dashboard access (wallboards). A link
-- grants anonymous read of exactly ONE dashboard's cached widget results, nothing
-- else. Only the SHA-256 hash of the token is stored; the plaintext token is shown
-- to the creator once. Gated globally by the 'shared_links_enabled' setting.
CREATE TABLE IF NOT EXISTS dashboard_shared_links (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dashboard_id UUID NOT NULL REFERENCES dashboards(id) ON DELETE CASCADE,
    token_hash CHAR(64) NOT NULL UNIQUE,
    token_prefix VARCHAR(16) NOT NULL,
    label VARCHAR(200),
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP,
    revoked_at TIMESTAMP,
    last_accessed_at TIMESTAMP
);
-- Defensive column adds for installs created by an older dashboards block.
ALTER TABLE dashboard_shared_links ADD COLUMN IF NOT EXISTS label VARCHAR(200);
ALTER TABLE dashboard_shared_links ADD COLUMN IF NOT EXISTS expires_at TIMESTAMP;
ALTER TABLE dashboard_shared_links ADD COLUMN IF NOT EXISTS revoked_at TIMESTAMP;
ALTER TABLE dashboard_shared_links ADD COLUMN IF NOT EXISTS last_accessed_at TIMESTAMP;
CREATE INDEX IF NOT EXISTS idx_dashboard_shared_links_dashboard_id ON dashboard_shared_links(dashboard_id);


-- ============================
-- Dictionaries System Tables
-- ============================

-- Dictionaries table: per-fractal lookup tables backed by ClickHouse dictionaries
CREATE TABLE IF NOT EXISTS dictionaries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT DEFAULT '',
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    key_column VARCHAR(255) NOT NULL DEFAULT 'key',
    columns JSONB NOT NULL DEFAULT '[]',
    row_count BIGINT DEFAULT 0,
    is_global BOOLEAN NOT NULL DEFAULT false,
    case_insensitive_keys BOOLEAN NOT NULL DEFAULT false,
    kind VARCHAR(16) NOT NULL DEFAULT 'value',
    source JSONB,
    source_status JSONB,
    pattern_prefilter BOOLEAN NOT NULL DEFAULT false,
    pattern_rev BIGINT NOT NULL DEFAULT 0,
    pattern_prefilter_keys JSONB NOT NULL DEFAULT '[]',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(fractal_id, name)
);

CREATE INDEX IF NOT EXISTS idx_dictionaries_fractal_id ON dictionaries(fractal_id);
CREATE INDEX IF NOT EXISTS idx_dictionaries_name ON dictionaries(name);
CREATE INDEX IF NOT EXISTS idx_dictionaries_created_by ON dictionaries(created_by);
CREATE INDEX IF NOT EXISTS idx_dictionaries_created_at ON dictionaries(created_at DESC);

DROP TRIGGER IF EXISTS update_dictionaries_updated_at ON dictionaries;
CREATE TRIGGER update_dictionaries_updated_at BEFORE UPDATE ON dictionaries
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Dictionary actions table for alert save to dictionary action type
CREATE TABLE IF NOT EXISTS dictionary_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    dictionary_name VARCHAR(255) NOT NULL DEFAULT '',
    max_logs_per_trigger INTEGER DEFAULT 1000,
    enabled BOOLEAN DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

ALTER TABLE dictionary_actions ADD COLUMN IF NOT EXISTS dictionary_name VARCHAR(255) NOT NULL DEFAULT '';
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='dictionary_actions' AND column_name='dictionary_id') THEN
    UPDATE dictionary_actions SET dictionary_name = d.name FROM dictionaries d WHERE dictionary_actions.dictionary_id = d.id AND dictionary_actions.dictionary_name = '';
  END IF;
END $$;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS dictionary_id;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS key_field;
ALTER TABLE dictionary_actions DROP COLUMN IF EXISTS field_mappings;

CREATE TABLE IF NOT EXISTS alert_dictionary_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    dictionary_action_id UUID NOT NULL REFERENCES dictionary_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, dictionary_action_id)
);

CREATE INDEX IF NOT EXISTS idx_dictionary_actions_enabled ON dictionary_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_dictionary_actions_created_by ON dictionary_actions(created_by);
CREATE INDEX IF NOT EXISTS idx_alert_dictionary_actions_alert ON alert_dictionary_actions(alert_id);
CREATE INDEX IF NOT EXISTS idx_alert_dictionary_actions_action ON alert_dictionary_actions(dictionary_action_id);

DROP TRIGGER IF EXISTS update_dictionary_actions_updated_at ON dictionary_actions;
CREATE TRIGGER update_dictionary_actions_updated_at BEFORE UPDATE ON dictionary_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Email actions for alerts
CREATE TABLE IF NOT EXISTS email_actions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    recipients TEXT[] NOT NULL DEFAULT '{}',
    subject_template TEXT NOT NULL DEFAULT '',
    body_template TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alert_email_actions (
    alert_id UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    email_action_id UUID NOT NULL REFERENCES email_actions(id) ON DELETE CASCADE,
    PRIMARY KEY (alert_id, email_action_id)
);

ALTER TABLE alert_executions ADD COLUMN IF NOT EXISTS email_results JSONB DEFAULT '[]';

CREATE INDEX IF NOT EXISTS idx_email_actions_enabled ON email_actions(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_email_actions_created_by ON email_actions(created_by);
CREATE INDEX IF NOT EXISTS idx_email_actions_name ON email_actions(name);
CREATE INDEX IF NOT EXISTS idx_alert_email_actions_alert ON alert_email_actions(alert_id);
CREATE INDEX IF NOT EXISTS idx_alert_email_actions_action ON alert_email_actions(email_action_id);

DROP TRIGGER IF EXISTS update_email_actions_updated_at ON email_actions;
CREATE TRIGGER update_email_actions_updated_at BEFORE UPDATE ON email_actions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Prisms System Tables
-- ============================

-- Prisms: virtual views that query across multiple fractals
CREATE TABLE IF NOT EXISTS prisms (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Many-to-many: a prism queries across multiple fractals
CREATE TABLE IF NOT EXISTS prism_members (
    prism_id   UUID NOT NULL REFERENCES prisms(id) ON DELETE CASCADE,
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    added_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (prism_id, fractal_id)
);

CREATE INDEX IF NOT EXISTS idx_prism_members_prism   ON prism_members(prism_id);
CREATE INDEX IF NOT EXISTS idx_prism_members_fractal ON prism_members(fractal_id);

DROP TRIGGER IF EXISTS update_prisms_updated_at ON prisms;
CREATE TRIGGER update_prisms_updated_at BEFORE UPDATE ON prisms
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Per-prism permissions for users and groups (mirrors fractal_permissions)
CREATE TABLE IF NOT EXISTS prism_permissions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    prism_id UUID NOT NULL REFERENCES prisms(id) ON DELETE CASCADE,
    username VARCHAR(50) REFERENCES users(username) ON DELETE CASCADE,
    group_id UUID REFERENCES groups(id) ON DELETE CASCADE,
    role VARCHAR(20) NOT NULL CHECK (role IN ('viewer', 'analyst', 'admin')),
    granted_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT prism_exactly_one_grantee CHECK (
        (username IS NOT NULL AND group_id IS NULL) OR
        (username IS NULL AND group_id IS NOT NULL)
    ),
    UNIQUE(prism_id, username),
    UNIQUE(prism_id, group_id)
);

CREATE INDEX IF NOT EXISTS idx_prism_permissions_prism_id ON prism_permissions(prism_id);
CREATE INDEX IF NOT EXISTS idx_prism_permissions_username ON prism_permissions(username) WHERE username IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_prism_permissions_group_id ON prism_permissions(group_id) WHERE group_id IS NOT NULL;

DROP TRIGGER IF EXISTS update_prism_permissions_updated_at ON prism_permissions;
CREATE TRIGGER update_prism_permissions_updated_at BEFORE UPDATE ON prism_permissions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Chat System Tables
-- ============================

CREATE TABLE IF NOT EXISTS chat_conversations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    title VARCHAR(255) NOT NULL DEFAULT 'New conversation',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
-- The model chosen with /model; NULL is the default.
ALTER TABLE chat_conversations ADD COLUMN IF NOT EXISTS model TEXT;

CREATE TABLE IF NOT EXISTS chat_messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES chat_conversations(id) ON DELETE CASCADE,
    role VARCHAR(20) NOT NULL,
    content TEXT NOT NULL DEFAULT '',
    tool_calls JSONB DEFAULT '[]',
    tool_results JSONB DEFAULT '[]',
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS chat_pending_tool_calls (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES chat_conversations(id) ON DELETE CASCADE,
    tool_call_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    arguments JSONB NOT NULL,
    requested_by VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL,
    resolved_at TIMESTAMP,
    decision VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_chat_conversations_fractal_id ON chat_conversations(fractal_id);
CREATE INDEX IF NOT EXISTS idx_chat_conversations_created_by ON chat_conversations(created_by);
CREATE INDEX IF NOT EXISTS idx_chat_conversations_updated_at ON chat_conversations(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_chat_messages_conversation_id ON chat_messages(conversation_id);
CREATE INDEX IF NOT EXISTS idx_chat_messages_created_at ON chat_messages(created_at ASC);
CREATE INDEX IF NOT EXISTS idx_chat_pending_tool_calls_open
    ON chat_pending_tool_calls(conversation_id) WHERE resolved_at IS NULL;

DROP TRIGGER IF EXISTS update_chat_conversations_updated_at ON chat_conversations;
CREATE TRIGGER update_chat_conversations_updated_at BEFORE UPDATE ON chat_conversations
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Alert cursor for guaranteed evaluation (cursor-based alert engine)
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS last_evaluated_at TIMESTAMP NOT NULL DEFAULT NOW();

-- Window duration for compound alerts (tumbling window evaluation, in seconds)
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS window_duration INTEGER DEFAULT NULL;

-- Scheduled alert fields (cron-based evaluation with configurable query window)
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS schedule_cron VARCHAR(100) DEFAULT NULL;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS query_window_seconds INTEGER DEFAULT NULL;

-- Global dictionaries: available to all fractals/prisms
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS is_global BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS idx_dictionaries_global ON dictionaries(is_global) WHERE is_global = true;

-- Presence tracking for chat conversations
CREATE TABLE IF NOT EXISTS chat_presence (
    conversation_id UUID NOT NULL REFERENCES chat_conversations(id) ON DELETE CASCADE,
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    last_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (conversation_id, username)
);
CREATE INDEX IF NOT EXISTS idx_chat_presence_conversation_id ON chat_presence(conversation_id);
CREATE INDEX IF NOT EXISTS idx_chat_presence_last_seen ON chat_presence(last_seen_at);

-- ============================
-- Chat Instructions (legacy, kept for migration compatibility)
-- ============================

CREATE TABLE IF NOT EXISTS chat_instructions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    content TEXT NOT NULL DEFAULT '',
    is_default BOOLEAN NOT NULL DEFAULT false,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_chat_instructions_fractal_id ON chat_instructions(fractal_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_chat_instructions_default_unique
    ON chat_instructions(fractal_id, is_default) WHERE is_default = true;

DROP TRIGGER IF EXISTS update_chat_instructions_updated_at ON chat_instructions;
CREATE TRIGGER update_chat_instructions_updated_at BEFORE UPDATE ON chat_instructions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

ALTER TABLE chat_conversations ADD COLUMN IF NOT EXISTS instruction_id UUID REFERENCES chat_instructions(id) ON DELETE SET NULL;

-- ============================
-- Instruction Libraries
-- ============================

CREATE TABLE IF NOT EXISTS instruction_libraries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    is_default BOOLEAN NOT NULL DEFAULT false,
    fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE,
    source VARCHAR(20) NOT NULL DEFAULT 'manual',
    repo_url TEXT NOT NULL DEFAULT '',
    branch VARCHAR(255) NOT NULL DEFAULT 'main',
    path TEXT NOT NULL DEFAULT '',
    auth_token TEXT NOT NULL DEFAULT '',
    sync_schedule VARCHAR(50) NOT NULL DEFAULT 'never',
    last_synced_at TIMESTAMP,
    last_sync_status TEXT NOT NULL DEFAULT '',
    last_sync_page_count INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT il_scope CHECK (
        (fractal_id IS NOT NULL AND prism_id IS NULL) OR
        (fractal_id IS NULL AND prism_id IS NOT NULL)
    )
);

ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS source VARCHAR(20) NOT NULL DEFAULT 'manual';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS repo_url TEXT NOT NULL DEFAULT '';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS branch VARCHAR(255) NOT NULL DEFAULT 'main';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS path TEXT NOT NULL DEFAULT '';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS auth_token TEXT NOT NULL DEFAULT '';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS sync_schedule VARCHAR(50) NOT NULL DEFAULT 'never';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS last_synced_at TIMESTAMP;
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS last_sync_status TEXT NOT NULL DEFAULT '';
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS last_sync_page_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE instruction_libraries ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;

CREATE UNIQUE INDEX IF NOT EXISTS idx_il_default_fractal ON instruction_libraries(fractal_id) WHERE is_default = true;
CREATE UNIQUE INDEX IF NOT EXISTS idx_il_default_prism ON instruction_libraries(prism_id) WHERE is_default = true;
CREATE INDEX IF NOT EXISTS idx_il_fractal ON instruction_libraries(fractal_id);
CREATE INDEX IF NOT EXISTS idx_il_prism ON instruction_libraries(prism_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_il_name_scope ON instruction_libraries(name, COALESCE(fractal_id, prism_id));

DROP TRIGGER IF EXISTS update_instruction_libraries_updated_at ON instruction_libraries;
CREATE TRIGGER update_instruction_libraries_updated_at BEFORE UPDATE ON instruction_libraries
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TABLE IF NOT EXISTS instruction_pages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    library_id UUID NOT NULL REFERENCES instruction_libraries(id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL DEFAULT '',
    always_include BOOLEAN NOT NULL DEFAULT false,
    sort_order INTEGER NOT NULL DEFAULT 0,
    source_path TEXT NOT NULL DEFAULT '',
    source_hash TEXT NOT NULL DEFAULT '',
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT ip_unique_name UNIQUE (library_id, name)
);

ALTER TABLE instruction_pages ADD COLUMN IF NOT EXISTS source_path TEXT NOT NULL DEFAULT '';
ALTER TABLE instruction_pages ADD COLUMN IF NOT EXISTS source_hash TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_ip_library ON instruction_pages(library_id);

DROP TRIGGER IF EXISTS update_instruction_pages_updated_at ON instruction_pages;
CREATE TRIGGER update_instruction_pages_updated_at BEFORE UPDATE ON instruction_pages
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Single-level folders for organising instruction pages within a library.
CREATE TABLE IF NOT EXISTS instruction_folders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    library_id UUID NOT NULL REFERENCES instruction_libraries(id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_if_library ON instruction_folders(library_id);

DROP TRIGGER IF EXISTS update_instruction_folders_updated_at ON instruction_folders;
CREATE TRIGGER update_instruction_folders_updated_at BEFORE UPDATE ON instruction_folders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Pages may belong to a folder; NULL means the library root. ON DELETE SET NULL so
-- deleting a folder drops its pages back to the root rather than destroying them.
ALTER TABLE instruction_pages ADD COLUMN IF NOT EXISTS folder_id UUID REFERENCES instruction_folders(id) ON DELETE SET NULL;
CREATE INDEX IF NOT EXISTS idx_ip_folder ON instruction_pages(folder_id);

CREATE TABLE IF NOT EXISTS conversation_libraries (
    conversation_id UUID NOT NULL REFERENCES chat_conversations(id) ON DELETE CASCADE,
    library_id UUID NOT NULL REFERENCES instruction_libraries(id) ON DELETE CASCADE,
    PRIMARY KEY (conversation_id, library_id)
);

CREATE INDEX IF NOT EXISTS idx_cl_conversation ON conversation_libraries(conversation_id);
CREATE INDEX IF NOT EXISTS idx_cl_library ON conversation_libraries(library_id);

-- Presence tracking for dashboards
CREATE TABLE IF NOT EXISTS dashboard_presence (
    dashboard_id UUID NOT NULL REFERENCES dashboards(id) ON DELETE CASCADE,
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    last_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dashboard_id, username)
);
CREATE INDEX IF NOT EXISTS idx_dashboard_presence_dashboard_id ON dashboard_presence(dashboard_id);
CREATE INDEX IF NOT EXISTS idx_dashboard_presence_last_seen ON dashboard_presence(last_seen_at);

-- ============================
-- Normalizers
-- ============================

CREATE TABLE IF NOT EXISTS normalizers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    transforms JSONB NOT NULL DEFAULT '[]',
    field_mappings JSONB NOT NULL DEFAULT '[]',
    value_mappings JSONB NOT NULL DEFAULT '[]',
    timestamp_fields JSONB NOT NULL DEFAULT '[]',
    is_default BOOLEAN NOT NULL DEFAULT false,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    -- Bumped on every content edit (Manager.Update). Ingested logs are stamped with
    -- "name@version" so normalization output is traceable back to the exact config.
    version INT NOT NULL DEFAULT 1
);

ALTER TABLE normalizers ADD COLUMN IF NOT EXISTS timestamp_fields JSONB NOT NULL DEFAULT '[]';
ALTER TABLE normalizers ADD COLUMN IF NOT EXISTS version INT NOT NULL DEFAULT 1;
ALTER TABLE normalizers ADD COLUMN IF NOT EXISTS value_mappings JSONB NOT NULL DEFAULT '[]';

CREATE UNIQUE INDEX IF NOT EXISTS idx_normalizers_default_unique
    ON normalizers(is_default) WHERE is_default = true;
CREATE INDEX IF NOT EXISTS idx_normalizers_name ON normalizers(name);

DROP TRIGGER IF EXISTS update_normalizers_updated_at ON normalizers;
CREATE TRIGGER update_normalizers_updated_at BEFORE UPDATE ON normalizers
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Observed pgr() severity distribution, accumulated from real queries.
-- Severity cutoffs are derived from this rather than hard-coded, so the share of edges an
-- analyst sees as high stays where the admin set it across scoring-model changes.
CREATE TABLE IF NOT EXISTS pgr_score_histogram (
    bucket     SMALLINT PRIMARY KEY,
    edge_count BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT now()
);

-- Seed the Bifract Default normalizer
INSERT INTO normalizers (name, description, transforms, field_mappings, timestamp_fields, is_default, created_by)
VALUES (
    'Bifract Default',
    'Flattens nested JSON, converts to snake_case, and lowercases all field names. Includes standard field mappings for common log sources.',
    '["flatten_leaf", "snake_case", "lowercase"]',
    '[
        {"sources": ["computer","host","@host","host_name"], "target": "computer_name"},
        {"sources": ["username","userprincipalname","target_user_name"], "target": "user"},
        {"sources": ["source_ip","orig_h","client_ip"], "target": "src_ip"},
        {"sources": ["destination_ip","resp_h","server_ip"], "target": "dst_ip"},
        {"sources": ["source_port","orig_p","client_port"], "target": "src_port"},
        {"sources": ["destination_port","resp_p","server_port"], "target": "dst_port"},
        {"sources": ["command_line"], "target": "commandline"},
        {"sources": ["hashes"], "target": "hash"}
    ]',
    '[
        {"field": "system_time", "format": "2006-01-02T15:04:05.999999999Z07:00"},
        {"field": "timestamp", "format": "2006-01-02T15:04:05.999999999Z07:00"},
        {"field": "@timestamp", "format": "2006-01-02T15:04:05.999999999Z07:00"},
        {"field": "time", "format": "2006-01-02T15:04:05.999999999Z07:00"},
        {"field": "utc_time", "format": "2006-01-02 15:04:05.000"}
    ]',
    true,
    'admin'
) ON CONFLICT (name) DO NOTHING;

-- ============================
-- Ingest Token System Tables
-- ============================

CREATE TABLE IF NOT EXISTS ingest_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT DEFAULT '',
    token_prefix VARCHAR(16) NOT NULL UNIQUE,
    token_hash VARCHAR(255) NOT NULL UNIQUE,
    token_value TEXT NOT NULL DEFAULT '',
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    parser_type VARCHAR(20) NOT NULL DEFAULT 'json',
    normalize BOOLEAN NOT NULL DEFAULT true,
    normalizer_id UUID REFERENCES normalizers(id) ON DELETE SET NULL,
    timestamp_fields JSONB DEFAULT '[]',
    is_active BOOLEAN DEFAULT true,
    is_default BOOLEAN DEFAULT false,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMP,
    usage_count BIGINT DEFAULT 0,
    log_count BIGINT DEFAULT 0,
    UNIQUE(fractal_id, name)
);

ALTER TABLE ingest_tokens ADD COLUMN IF NOT EXISTS token_value TEXT NOT NULL DEFAULT '';
ALTER TABLE ingest_tokens ADD COLUMN IF NOT EXISTS normalizer_id UUID REFERENCES normalizers(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_ingest_tokens_token_hash ON ingest_tokens(token_hash);
CREATE INDEX IF NOT EXISTS idx_ingest_tokens_token_prefix ON ingest_tokens(token_prefix);
CREATE INDEX IF NOT EXISTS idx_ingest_tokens_fractal_id ON ingest_tokens(fractal_id);

DROP TRIGGER IF EXISTS update_ingest_tokens_updated_at ON ingest_tokens;
CREATE TRIGGER update_ingest_tokens_updated_at BEFORE UPDATE ON ingest_tokens
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Add query column to comments (stores the active BQL query when comment was created)
ALTER TABLE comments ADD COLUMN IF NOT EXISTS query TEXT DEFAULT '';

-- ============================
-- Saved Queries
-- ============================
CREATE TABLE IF NOT EXISTS saved_queries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    query_text TEXT NOT NULL,
    tags TEXT[] DEFAULT '{}',
    variables JSONB DEFAULT '[]',
    fractal_id UUID NOT NULL REFERENCES fractals(id) ON DELETE CASCADE,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(fractal_id, name)
);

CREATE INDEX IF NOT EXISTS idx_saved_queries_fractal_id ON saved_queries(fractal_id);
CREATE INDEX IF NOT EXISTS idx_saved_queries_tags ON saved_queries USING GIN(tags);
CREATE INDEX IF NOT EXISTS idx_saved_queries_created_at ON saved_queries(created_at DESC);

DROP TRIGGER IF EXISTS update_saved_queries_updated_at ON saved_queries;
CREATE TRIGGER update_saved_queries_updated_at BEFORE UPDATE ON saved_queries
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Collaboration columns (defensive; older installs created the table above without these).
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS description  TEXT;
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS visibility   VARCHAR(16) NOT NULL DEFAULT 'shared';
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS last_used_at TIMESTAMP;
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS use_count    INTEGER NOT NULL DEFAULT 0;
-- Remembered @name -> value variable bindings, persisted with the saved query
-- so reopening it restores the values the author last ran it with.
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS variables    JSONB DEFAULT '[]';

-- Persisted time range, applied when the query is run. time_range holds the
-- picker token (preset like '24h', or 'relative'/'custom'/'all'); custom_start/
-- custom_end hold an absolute span; relative_n/relative_unit hold a relative one.
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS time_range    VARCHAR(32);
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS custom_start  TIMESTAMP;
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS custom_end    TIMESTAMP;
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS relative_n    INTEGER;
ALTER TABLE saved_queries ADD COLUMN IF NOT EXISTS relative_unit VARCHAR(16);

-- Per-user favorites. A shared saved query cannot store one user's pin on the
-- row itself, so favorites live in their own join table.
CREATE TABLE IF NOT EXISTS saved_query_favorites (
    username       VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    saved_query_id UUID NOT NULL REFERENCES saved_queries(id) ON DELETE CASCADE,
    created_at     TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (username, saved_query_id)
);
CREATE INDEX IF NOT EXISTS idx_saved_query_favorites_user ON saved_query_favorites(username);

-- ============================
-- Query History (per-user recent queries, synced server-side so history
-- follows the user across browsers/devices, scoped per fractal or prism).
-- ============================
CREATE TABLE IF NOT EXISTS query_history (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username     VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    query_text   TEXT NOT NULL,
    time_range   VARCHAR(32),
    custom_start TIMESTAMP,
    custom_end   TIMESTAMP,
    result_count BIGINT,
    duration_ms  INTEGER,
    status       VARCHAR(16),
    run_count    INTEGER NOT NULL DEFAULT 1,
    first_run_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_run_at  TIMESTAMP NOT NULL DEFAULT NOW(),
    fractal_id   UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id     UUID REFERENCES prisms(id) ON DELETE CASCADE,
    CONSTRAINT query_history_scope_check CHECK (
        (fractal_id IS NOT NULL AND prism_id IS NULL) OR
        (fractal_id IS NULL AND prism_id IS NOT NULL)
    )
);

-- Dedup key: one row per (user, scope, query). md5(query_text) keeps the index
-- within btree size limits for arbitrarily long queries. COALESCE collapses the
-- nullable scope columns so NULLs do not defeat the unique constraint. The same
-- expression is used as the ON CONFLICT target in the record-run upsert.
CREATE UNIQUE INDEX IF NOT EXISTS idx_query_history_dedup
    ON query_history (username, md5(query_text), COALESCE(fractal_id, prism_id));
CREATE INDEX IF NOT EXISTS idx_query_history_list
    ON query_history (username, COALESCE(fractal_id, prism_id), last_run_at DESC);

-- Relative range components (n + unit), so a relative range like "last 3 hours"
-- is fully restorable when re-running a history entry (time_range only stores
-- the 'relative' token).
ALTER TABLE query_history ADD COLUMN IF NOT EXISTS relative_n    INTEGER;
ALTER TABLE query_history ADD COLUMN IF NOT EXISTS relative_unit VARCHAR(16);

-- ============================
-- Context Links System Tables
-- ============================

CREATE TABLE IF NOT EXISTS context_links (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    short_name VARCHAR(255) NOT NULL UNIQUE,
    match_fields TEXT[] NOT NULL DEFAULT '{}',
    validation_regex VARCHAR(500) DEFAULT '',
    context_link TEXT NOT NULL,
    redirect_warning BOOLEAN DEFAULT true,
    enabled BOOLEAN DEFAULT true,
    is_default BOOLEAN DEFAULT false,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_context_links_enabled ON context_links(enabled) WHERE enabled = true;
CREATE INDEX IF NOT EXISTS idx_context_links_short_name ON context_links(short_name);

DROP TRIGGER IF EXISTS update_context_links_updated_at ON context_links;
CREATE TRIGGER update_context_links_updated_at BEFORE UPDATE ON context_links
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================
-- Alert Feeds System Tables
-- ============================

CREATE TABLE IF NOT EXISTS alert_feeds (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    description TEXT DEFAULT '',
    repo_url TEXT NOT NULL,
    branch VARCHAR(255) DEFAULT 'main',
    path VARCHAR(1024) DEFAULT '',
    auth_token TEXT DEFAULT '',
    normalizer_id UUID REFERENCES normalizers(id) ON DELETE SET NULL,
    sync_schedule VARCHAR(50) NOT NULL DEFAULT 'daily',
    min_level VARCHAR(50) DEFAULT '',
    min_status VARCHAR(50) DEFAULT '',
    enabled BOOLEAN DEFAULT true,
    fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE,
    last_synced_at TIMESTAMP,
    last_sync_status TEXT DEFAULT '',
    last_sync_rule_count INTEGER DEFAULT 0,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    CONSTRAINT alert_feeds_scope_check CHECK (
        (fractal_id IS NOT NULL AND prism_id IS NULL) OR
        (fractal_id IS NULL AND prism_id IS NOT NULL)
    )
);
ALTER TABLE alert_feeds ADD COLUMN IF NOT EXISTS min_level VARCHAR(50) DEFAULT '';
ALTER TABLE alert_feeds ADD COLUMN IF NOT EXISTS min_status VARCHAR(50) DEFAULT '';
ALTER TABLE alert_feeds ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE alert_feeds DROP CONSTRAINT IF EXISTS alert_feeds_name_fractal_id_key;
ALTER TABLE alert_feeds DROP CONSTRAINT IF EXISTS alert_feeds_scope_check;
ALTER TABLE alert_feeds ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE alert_feeds ADD CONSTRAINT alert_feeds_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_feeds_name_scope ON alert_feeds (name, COALESCE(fractal_id, prism_id));

CREATE INDEX IF NOT EXISTS idx_alert_feeds_fractal_id ON alert_feeds(fractal_id);
CREATE INDEX IF NOT EXISTS idx_alert_feeds_prism_id ON alert_feeds(prism_id);
CREATE INDEX IF NOT EXISTS idx_alert_feeds_enabled ON alert_feeds(enabled) WHERE enabled = true;

DROP TRIGGER IF EXISTS update_alert_feeds_updated_at ON alert_feeds;
CREATE TRIGGER update_alert_feeds_updated_at BEFORE UPDATE ON alert_feeds
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Feed columns on alerts
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS feed_id UUID REFERENCES alert_feeds(id) ON DELETE CASCADE;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS feed_rule_path TEXT DEFAULT '';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS feed_rule_hash TEXT DEFAULT '';

ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_name_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_alerts_feed_rule ON alerts(feed_id, feed_rule_path) WHERE feed_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_alerts_feed_id ON alerts(feed_id) WHERE feed_id IS NOT NULL;

-- Every rule a feed's repository offers, whether or not it became an alert. The
-- alerts table only records what was imported, so it cannot answer "what exists
-- for this ATT&CK technique that we are not running, and why not".
CREATE TABLE IF NOT EXISTS feed_rule_catalog (
    feed_id      UUID NOT NULL REFERENCES alert_feeds(id) ON DELETE CASCADE,
    path         TEXT NOT NULL,
    title        TEXT NOT NULL DEFAULT '',
    level        VARCHAR(20) NOT NULL DEFAULT '',
    status       VARCHAR(20) NOT NULL DEFAULT '',
    tags         TEXT[] NOT NULL DEFAULT '{}',
    rule_hash    TEXT NOT NULL DEFAULT '',
    imported     BOOLEAN NOT NULL DEFAULT false,
    -- '' when imported, otherwise min_level, min_status, translate_error or parse_error.
    skip_reason  TEXT NOT NULL DEFAULT '',
    skip_detail  TEXT NOT NULL DEFAULT '',
    last_seen_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (feed_id, path)
);

CREATE INDEX IF NOT EXISTS idx_feed_rule_catalog_tags ON feed_rule_catalog USING GIN(tags);
CREATE INDEX IF NOT EXISTS idx_feed_rule_catalog_pending ON feed_rule_catalog(feed_id) WHERE imported = false;

-- Default context links (Timesketch-inspired)
INSERT INTO context_links (short_name, match_fields, validation_regex, context_link, redirect_warning, enabled, is_default, created_by) VALUES
    ('VirusTotal Hash Lookup', '{md5,sha1,sha256,hash,file_hash,process_hash,imphash}', '^[a-fA-F0-9]{32,64}$', 'https://www.virustotal.com/gui/search/<ATTR_VALUE>', true, true, true, 'admin'),
    ('VirusTotal URL Lookup', '{url,dest_url,source_url,target_url,uri}', '^https?://', 'https://www.virustotal.com/gui/search/<ATTR_VALUE>', true, true, true, 'admin'),
    ('urlscan.io', '{url,dest_url,source_url,target_url,uri}', '^https?://', 'https://urlscan.io/search/#<ATTR_VALUE>', true, true, true, 'admin'),
    ('URLhaus', '{url,dest_url,source_url,target_url,uri}', '^https?://', 'https://urlhaus.abuse.ch/browse.php?search=<ATTR_VALUE>', true, true, true, 'admin'),
    ('AlienVault OTX - Hash', '{md5,sha1,sha256,hash,file_hash}', '^[a-fA-F0-9]{32,64}$', 'https://otx.alienvault.com/indicator/file/<ATTR_VALUE>', true, true, true, 'admin'),
    ('AlienVault OTX - Domain', '{domain,hostname,dest_host,source_host,dns_query}', '^[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', 'https://otx.alienvault.com/indicator/domain/<ATTR_VALUE>', true, true, true, 'admin'),
    ('AlienVault OTX - IP', '{ip,src_ip,dst_ip,dest_ip,source_ip,remote_ip,client_ip}', '^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$', 'https://otx.alienvault.com/indicator/ip/<ATTR_VALUE>', true, true, true, 'admin')
ON CONFLICT (short_name) DO NOTHING;

-- Sessions table for shared session storage across replicas
CREATE TABLE IF NOT EXISTS sessions (
    session_id VARCHAR(64) PRIMARY KEY,
    username VARCHAR(50) NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL,
    selected_fractal VARCHAR(36),
    selected_prism VARCHAR(36),
    mfa_pending BOOLEAN NOT NULL DEFAULT FALSE
);
-- A session that has passed the password but not the second factor. It exists
-- so the pending state survives a restart and is shared across replicas, and it
-- authorizes nothing until the code is verified.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS mfa_pending BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_sessions_username ON sessions(username);
CREATE INDEX IF NOT EXISTS idx_sessions_expires_at ON sessions(expires_at);

-- Cross-replica relay for SSE. The hub is per-process, so with more than one
-- app replica two collaborators on the same notebook or dashboard land on
-- different pods and never see each other's events. Publishers insert here and
-- pg_notify the row id; every replica listens and delivers to its own clients.
-- The payload goes in the row rather than the notification because NOTIFY is
-- capped at 8000 bytes and query results routinely exceed that.
CREATE TABLE IF NOT EXISTS sse_events (
    id BIGSERIAL PRIMARY KEY,
    origin VARCHAR(64) NOT NULL,
    room TEXT NOT NULL,
    exclude_client_id VARCHAR(64) NOT NULL DEFAULT '',
    payload BYTEA NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sse_events_created_at ON sse_events(created_at);

-- ============================
-- Fix FK constraints: created_by/added_by/granted_by on shared resources
-- should SET NULL on user deletion, not CASCADE (which would destroy shared data).
-- ============================
DO $$ BEGIN
  -- fractals.created_by
  ALTER TABLE fractals DROP CONSTRAINT IF EXISTS fractals_created_by_fkey;
  ALTER TABLE fractals ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE fractals ADD CONSTRAINT fractals_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- alerts.created_by
  ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_created_by_fkey;
  ALTER TABLE alerts ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE alerts ADD CONSTRAINT alerts_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- webhook_actions.created_by
  ALTER TABLE webhook_actions DROP CONSTRAINT IF EXISTS webhook_actions_created_by_fkey;
  ALTER TABLE webhook_actions ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE webhook_actions ADD CONSTRAINT webhook_actions_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- groups.created_by
  ALTER TABLE groups DROP CONSTRAINT IF EXISTS groups_created_by_fkey;
  ALTER TABLE groups ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE groups ADD CONSTRAINT groups_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- group_members.added_by
  ALTER TABLE group_members DROP CONSTRAINT IF EXISTS group_members_added_by_fkey;
  ALTER TABLE group_members ALTER COLUMN added_by DROP NOT NULL;
  ALTER TABLE group_members ADD CONSTRAINT group_members_added_by_fkey
    FOREIGN KEY (added_by) REFERENCES users(username) ON DELETE SET NULL;

  -- fractal_permissions.granted_by
  ALTER TABLE fractal_permissions DROP CONSTRAINT IF EXISTS fractal_permissions_granted_by_fkey;
  ALTER TABLE fractal_permissions ALTER COLUMN granted_by DROP NOT NULL;
  ALTER TABLE fractal_permissions ADD CONSTRAINT fractal_permissions_granted_by_fkey
    FOREIGN KEY (granted_by) REFERENCES users(username) ON DELETE SET NULL;

  -- fractal_actions.created_by
  ALTER TABLE fractal_actions DROP CONSTRAINT IF EXISTS fractal_actions_created_by_fkey;
  ALTER TABLE fractal_actions ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE fractal_actions ADD CONSTRAINT fractal_actions_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- dictionaries.created_by
  ALTER TABLE dictionaries DROP CONSTRAINT IF EXISTS dictionaries_created_by_fkey;
  ALTER TABLE dictionaries ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE dictionaries ADD CONSTRAINT dictionaries_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- dictionary_actions.created_by
  ALTER TABLE dictionary_actions DROP CONSTRAINT IF EXISTS dictionary_actions_created_by_fkey;
  ALTER TABLE dictionary_actions ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE dictionary_actions ADD CONSTRAINT dictionary_actions_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- api_keys.created_by
  ALTER TABLE api_keys DROP CONSTRAINT IF EXISTS api_keys_created_by_fkey;
  ALTER TABLE api_keys ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE api_keys ADD CONSTRAINT api_keys_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- notebooks.created_by
  ALTER TABLE notebooks DROP CONSTRAINT IF EXISTS notebooks_created_by_fkey;
  ALTER TABLE notebooks ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE notebooks ADD CONSTRAINT notebooks_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- dashboards.created_by
  ALTER TABLE dashboards DROP CONSTRAINT IF EXISTS dashboards_created_by_fkey;
  ALTER TABLE dashboards ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE dashboards ADD CONSTRAINT dashboards_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- normalizers.created_by
  ALTER TABLE normalizers DROP CONSTRAINT IF EXISTS normalizers_created_by_fkey;
  ALTER TABLE normalizers ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE normalizers ADD CONSTRAINT normalizers_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- ingest_tokens.created_by
  ALTER TABLE ingest_tokens DROP CONSTRAINT IF EXISTS ingest_tokens_created_by_fkey;
  ALTER TABLE ingest_tokens ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE ingest_tokens ADD CONSTRAINT ingest_tokens_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- saved_queries.created_by
  ALTER TABLE saved_queries DROP CONSTRAINT IF EXISTS saved_queries_created_by_fkey;
  ALTER TABLE saved_queries ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE saved_queries ADD CONSTRAINT saved_queries_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- context_links.created_by
  ALTER TABLE context_links DROP CONSTRAINT IF EXISTS context_links_created_by_fkey;
  ALTER TABLE context_links ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE context_links ADD CONSTRAINT context_links_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- chat_conversations.created_by
  ALTER TABLE chat_conversations DROP CONSTRAINT IF EXISTS chat_conversations_created_by_fkey;
  ALTER TABLE chat_conversations ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE chat_conversations ADD CONSTRAINT chat_conversations_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- chat_instructions.created_by
  ALTER TABLE chat_instructions DROP CONSTRAINT IF EXISTS chat_instructions_created_by_fkey;
  ALTER TABLE chat_instructions ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE chat_instructions ADD CONSTRAINT chat_instructions_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- instruction_libraries.created_by
  ALTER TABLE instruction_libraries DROP CONSTRAINT IF EXISTS instruction_libraries_created_by_fkey;
  ALTER TABLE instruction_libraries ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE instruction_libraries ADD CONSTRAINT instruction_libraries_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- instruction_pages.created_by
  ALTER TABLE instruction_pages DROP CONSTRAINT IF EXISTS instruction_pages_created_by_fkey;
  ALTER TABLE instruction_pages ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE instruction_pages ADD CONSTRAINT instruction_pages_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- alert_feeds.created_by (already SET NULL, ensure constraint name matches)
  ALTER TABLE alert_feeds DROP CONSTRAINT IF EXISTS alert_feeds_created_by_fkey;
  ALTER TABLE alert_feeds ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE alert_feeds ADD CONSTRAINT alert_feeds_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;

  -- prisms.created_by (ensure constraint is correct for pre-existing installs)
  ALTER TABLE prisms DROP CONSTRAINT IF EXISTS prisms_created_by_fkey;
  ALTER TABLE prisms ALTER COLUMN created_by DROP NOT NULL;
  ALTER TABLE prisms ADD CONSTRAINT prisms_created_by_fkey
    FOREIGN KEY (created_by) REFERENCES users(username) ON DELETE SET NULL;
END $$;

-- ============================
-- Prism Scoping for All Feature Tables
-- (must be after ALL tables are created)
-- ============================
ALTER TABLE alerts              ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE notebooks           ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE dashboards          ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE dictionaries        ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE saved_queries       ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE comments            ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE chat_conversations  ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
-- alert_executions is the audit trail for every alert trigger. Before prism
-- support this table only had fractal_id, so prism-scoped alerts silently
-- failed to record executions (NOT NULL constraint rejects empty fractal_id).
ALTER TABLE alert_executions    ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;

ALTER TABLE alerts              ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE notebooks           ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE dashboards          ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE dictionaries        ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE saved_queries       ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE comments            ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE chat_conversations  ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE alert_executions    ALTER COLUMN fractal_id DROP NOT NULL;

CREATE INDEX IF NOT EXISTS idx_alerts_prism_id              ON alerts(prism_id)              WHERE prism_id IS NOT NULL;

-- Manual alert names are unique per fractal or prism, as feed names are. Created once prism_id
-- exists, which a fresh install adds above.
DROP INDEX IF EXISTS idx_alerts_name_manual;
CREATE UNIQUE INDEX IF NOT EXISTS idx_alerts_name_manual_scope ON alerts (name, COALESCE(fractal_id, prism_id)) WHERE feed_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_notebooks_prism_id           ON notebooks(prism_id)           WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_dashboards_prism_id          ON dashboards(prism_id)          WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_dictionaries_prism_id        ON dictionaries(prism_id)        WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_saved_queries_prism_id       ON saved_queries(prism_id)       WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_comments_prism_id            ON comments(prism_id)            WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_chat_conversations_prism_id  ON chat_conversations(prism_id)  WHERE prism_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_dictionaries_prism_name   ON dictionaries(prism_id, name)  WHERE prism_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_saved_queries_prism_name  ON saved_queries(prism_id, name) WHERE prism_id IS NOT NULL;

ALTER TABLE api_keys            ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE api_keys            ALTER COLUMN fractal_id DROP NOT NULL;
CREATE INDEX IF NOT EXISTS idx_api_keys_prism_id             ON api_keys(prism_id)             WHERE prism_id IS NOT NULL;

-- Strict exactly-one-of(fractal_id, prism_id) CHECK constraints for every
-- scoped table. Required to prevent rows with BOTH scopes set (would leak
-- across scopes) or NEITHER set (would be invisible everywhere). Before
-- installing the constraints we normalize any existing bad rows: if both
-- scopes are set we trust prism (the fractal was likely a stale backfill
-- from the pre-prism era); if neither is set we fall back to the default
-- fractal so the row stays accessible.

-- Normalization pass: run BEFORE installing the constraints so ALTER CHECK
-- doesn't reject existing corrupted rows.
--
-- NOTE: alert_executions is tricky. A running install may have execution
-- records that were rejected or silently mis-scoped in the past; we fall
-- back to the parent alert's current scope for any rows that have neither
-- set, rather than defaulting them all to the default fractal.
UPDATE alerts            SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE comments          SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE notebooks         SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE dashboards        SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE dictionaries      SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE saved_queries     SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE chat_conversations SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE alert_executions  SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;

UPDATE alerts            SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE comments          SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE notebooks         SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE dashboards        SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE dictionaries      SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE saved_queries     SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE chat_conversations SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;

-- alert_executions: inherit scope from the parent alert for rows that have
-- neither set. This handles rows that were previously rejected/orphaned.
UPDATE alert_executions ae
SET fractal_id = a.fractal_id, prism_id = a.prism_id
FROM alerts a
WHERE ae.alert_id = a.id AND ae.fractal_id IS NULL AND ae.prism_id IS NULL;

ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_scope_check;
ALTER TABLE alerts ADD CONSTRAINT alerts_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE comments DROP CONSTRAINT IF EXISTS comments_scope_check;
ALTER TABLE comments ADD CONSTRAINT comments_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE notebooks DROP CONSTRAINT IF EXISTS notebooks_scope_check;
ALTER TABLE notebooks ADD CONSTRAINT notebooks_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE dashboards DROP CONSTRAINT IF EXISTS dashboards_scope_check;
ALTER TABLE dashboards ADD CONSTRAINT dashboards_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE dictionaries DROP CONSTRAINT IF EXISTS dictionaries_scope_check;
ALTER TABLE dictionaries ADD CONSTRAINT dictionaries_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE saved_queries DROP CONSTRAINT IF EXISTS saved_queries_scope_check;
ALTER TABLE saved_queries ADD CONSTRAINT saved_queries_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE chat_conversations DROP CONSTRAINT IF EXISTS chat_conversations_scope_check;
ALTER TABLE chat_conversations ADD CONSTRAINT chat_conversations_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE alert_executions DROP CONSTRAINT IF EXISTS alert_executions_scope_check;
ALTER TABLE alert_executions ADD CONSTRAINT alert_executions_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_alert_executions_prism_id ON alert_executions(prism_id) WHERE prism_id IS NOT NULL;
-- An instance-wide key is not a scoped key: it carries no fractal, no prism and
-- no scope role. Existing rows are normalized before the constraint is installed.
ALTER TABLE api_keys DROP CONSTRAINT IF EXISTS api_keys_scope_check;
UPDATE api_keys SET fractal_id = NULL, prism_id = NULL, role = '' WHERE tenant_admin;
ALTER TABLE api_keys ADD CONSTRAINT api_keys_scope_check CHECK (
    (tenant_admin AND fractal_id IS NULL AND prism_id IS NULL AND role = '') OR
    (NOT tenant_admin AND ((fractal_id IS NOT NULL) <> (prism_id IS NOT NULL)))
);
ALTER TABLE api_keys DROP CONSTRAINT IF EXISTS api_keys_tenant_admin_expires;
ALTER TABLE api_keys ADD CONSTRAINT api_keys_tenant_admin_expires
    CHECK (NOT tenant_admin OR expires_at IS NOT NULL);

-- ============================
-- Fractal/Prism Scoping for Action Tables
-- ============================
ALTER TABLE webhook_actions    ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE webhook_actions    ADD COLUMN IF NOT EXISTS prism_id   UUID REFERENCES prisms(id)   ON DELETE CASCADE;
ALTER TABLE fractal_actions    ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE fractal_actions    ADD COLUMN IF NOT EXISTS prism_id   UUID REFERENCES prisms(id)   ON DELETE CASCADE;
ALTER TABLE dictionary_actions ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE dictionary_actions ADD COLUMN IF NOT EXISTS prism_id   UUID REFERENCES prisms(id)   ON DELETE CASCADE;
ALTER TABLE email_actions      ADD COLUMN IF NOT EXISTS fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE;
ALTER TABLE email_actions      ADD COLUMN IF NOT EXISTS prism_id   UUID REFERENCES prisms(id)   ON DELETE CASCADE;

-- Normalize corrupted action rows BEFORE installing CHECK constraints so
-- ALTER CHECK doesn't reject existing bad rows and block server startup.
-- Trust prism when both are set (matches the repair rule for other tables).
UPDATE webhook_actions    SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE fractal_actions    SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE dictionary_actions SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;
UPDATE email_actions      SET fractal_id = NULL WHERE fractal_id IS NOT NULL AND prism_id IS NOT NULL;

-- Backfill unscoped action rows into the default fractal
UPDATE webhook_actions    SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE fractal_actions    SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE dictionary_actions SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;
UPDATE email_actions      SET fractal_id = (SELECT id FROM fractals WHERE is_default = true LIMIT 1) WHERE fractal_id IS NULL AND prism_id IS NULL;

-- Exactly one scope column must be set per row
ALTER TABLE webhook_actions    DROP CONSTRAINT IF EXISTS webhook_actions_scope_check;
ALTER TABLE webhook_actions    ADD  CONSTRAINT webhook_actions_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE fractal_actions    DROP CONSTRAINT IF EXISTS fractal_actions_scope_check;
ALTER TABLE fractal_actions    ADD  CONSTRAINT fractal_actions_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE dictionary_actions DROP CONSTRAINT IF EXISTS dictionary_actions_scope_check;
ALTER TABLE dictionary_actions ADD  CONSTRAINT dictionary_actions_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
ALTER TABLE email_actions      DROP CONSTRAINT IF EXISTS email_actions_scope_check;
ALTER TABLE email_actions      ADD  CONSTRAINT email_actions_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);

-- Replace global unique name constraints with per-scope unique indexes
ALTER TABLE webhook_actions    DROP CONSTRAINT IF EXISTS webhook_actions_name_key;
ALTER TABLE fractal_actions    DROP CONSTRAINT IF EXISTS fractal_actions_name_key;
ALTER TABLE dictionary_actions DROP CONSTRAINT IF EXISTS dictionary_actions_name_key;
ALTER TABLE email_actions      DROP CONSTRAINT IF EXISTS email_actions_name_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_webhook_actions_fractal_name    ON webhook_actions(fractal_id, name)    WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_webhook_actions_prism_name      ON webhook_actions(prism_id, name)      WHERE prism_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_fractal_actions_fractal_name    ON fractal_actions(fractal_id, name)    WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_fractal_actions_prism_name      ON fractal_actions(prism_id, name)      WHERE prism_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_dictionary_actions_fractal_name ON dictionary_actions(fractal_id, name) WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_dictionary_actions_prism_name   ON dictionary_actions(prism_id, name)   WHERE prism_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_email_actions_fractal_name      ON email_actions(fractal_id, name)      WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_email_actions_prism_name        ON email_actions(prism_id, name)        WHERE prism_id IS NOT NULL;

-- Scope lookup indexes
CREATE INDEX IF NOT EXISTS idx_webhook_actions_fractal_id    ON webhook_actions(fractal_id)    WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_webhook_actions_prism_id      ON webhook_actions(prism_id)      WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_fractal_actions_fractal_id    ON fractal_actions(fractal_id)    WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_fractal_actions_prism_id      ON fractal_actions(prism_id)      WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_dictionary_actions_fractal_id ON dictionary_actions(fractal_id) WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_dictionary_actions_prism_id   ON dictionary_actions(prism_id)   WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_email_actions_fractal_id      ON email_actions(fractal_id)      WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_email_actions_prism_id        ON email_actions(prism_id)        WHERE prism_id IS NOT NULL;

-- ============================
-- Schema Fields (custom ClickHouse type hints / skip indexes)
-- ============================
CREATE TABLE IF NOT EXISTS clickhouse_schema_fields (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    field_name  VARCHAR(255) NOT NULL UNIQUE,
    index_type  VARCHAR(32)  NOT NULL DEFAULT 'bloom_filter',
    created_by  VARCHAR(255) NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- Tracks the background ClickHouse reconcile (type hint + skip index):
    -- pending while the ALTER runs, active on success, error on failure.
    sync_status VARCHAR(16)  NOT NULL DEFAULT 'active',
    sync_error  TEXT         NOT NULL DEFAULT ''
);
ALTER TABLE clickhouse_schema_fields ADD COLUMN IF NOT EXISTS sync_status VARCHAR(16) NOT NULL DEFAULT 'active';
ALTER TABLE clickhouse_schema_fields ADD COLUMN IF NOT EXISTS sync_error  TEXT         NOT NULL DEFAULT '';

-- Fields an admin has explicitly dismissed from the schema suggestions list.
-- This is deliberately a durable per-field decision rather than a per-user snooze:
-- a suggestion that keeps returning is either worth acting on or worth silencing
-- for everyone, and a shared, inspectable, reversible record beats a timer that
-- expires and re-nags. Also suppresses the field from the capacity warning.
CREATE TABLE IF NOT EXISTS schema_field_ignored (
    field_name VARCHAR(255) PRIMARY KEY,
    ignored_by VARCHAR(255) NOT NULL DEFAULT '',
    ignored_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Fields that have spilled past max_dynamic_paths and lost their own column, so
-- queries on them scan every row. Detecting this needs the JSON column itself
-- (~10x the cost of the flat norm_log sample and scaling with path count), so a
-- background monitor writes findings here and every replica reads them cheaply
-- instead of each recomputing on page load.
CREATE TABLE IF NOT EXISTS schema_field_overflow (
    field_name  VARCHAR(255) PRIMARY KEY,
    rows_seen   BIGINT       NOT NULL DEFAULT 0,
    detected_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Persisted results of the background schema sweep. The schema tab reads only
-- these tables, so the page renders in Postgres time no matter how large logs is.
CREATE TABLE IF NOT EXISTS schema_field_stats (
    fractal_id    VARCHAR(64)  NOT NULL,
    field_name    VARCHAR(255) NOT NULL,
    present       BIGINT       NOT NULL DEFAULT 0,
    cardinality   BIGINT       NOT NULL DEFAULT 0,
    -- [{"value":..,"count":..,"error":..}], approx_top_k output.
    top_values    JSONB        NOT NULL DEFAULT '[]',
    -- Compressed size of the field's own sub-column. Only type-hinted fields have
    -- one that ClickHouse accounts for separately; a dynamic path's bytes are not
    -- broken out in part metadata, so it stays 0 until the field is reserved.
    bytes_on_disk BIGINT       NOT NULL DEFAULT 0,
    PRIMARY KEY (fractal_id, field_name)
);
-- present is exact when the path rollup has counts; sample_present is the field's count
-- within the value sample, the denominator for its top values' shares. Rows written
-- before it existed held the sample's count in present, so they are filled once.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = 'schema_field_stats' AND column_name = 'sample_present') THEN
        ALTER TABLE schema_field_stats ADD COLUMN sample_present BIGINT NOT NULL DEFAULT 0;
        UPDATE schema_field_stats SET sample_present = present;
    END IF;
END $$;

-- One row per fractal the sweep measured: its sample size, coverage denominator
-- (total_rows) and the column-budget figures only ClickHouse part metadata can answer.
CREATE TABLE IF NOT EXISTS schema_fractal_stats (
    fractal_id    VARCHAR(64) PRIMARY KEY,
    sampled_rows  BIGINT      NOT NULL DEFAULT 0,
    -- Most dynamic paths held by any one part, from JSONDynamicPaths.
    -- max_dynamic_paths is a per-part budget, so this, not the union of names
    -- across parts, is the used capacity.
    max_paths     INT         NOT NULL DEFAULT 0,
    total_bytes   BIGINT      NOT NULL DEFAULT 0,
    sampled_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Rows the presence counts cover: all retention from the path rollup, else sampled_rows,
-- which is what rows written before it existed were measured over.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = 'schema_fractal_stats' AND column_name = 'total_rows') THEN
        ALTER TABLE schema_fractal_stats ADD COLUMN total_rows BIGINT NOT NULL DEFAULT 0;
        UPDATE schema_fractal_stats SET total_rows = sampled_rows;
    END IF;
END $$;

-- How often each field is referenced by saved BQL, and by what. Derived by
-- parsing every alert, widget, saved query, and recent history entry, which is
-- far too much work to repeat per page load.
CREATE TABLE IF NOT EXISTS schema_field_usage (
    field_name  VARCHAR(255) PRIMARY KEY,
    weight      INT          NOT NULL DEFAULT 0,
    -- [{"kind":..,"title":..}], capped server-side.
    refs        JSONB        NOT NULL DEFAULT '[]',
    computed_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ============================
-- Analytics models
-- ============================
CREATE TABLE IF NOT EXISTS analytics_models (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id      UUID         REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id        UUID         REFERENCES prisms(id)   ON DELETE CASCADE,
    name            VARCHAR(255) NOT NULL,
    description     TEXT         NOT NULL DEFAULT '',
    model_type      VARCHAR(50)  NOT NULL,
    definition      JSONB        NOT NULL DEFAULT '{}',
    ch_table_name   VARCHAR(255) NOT NULL DEFAULT '',
    ch_mv_name      VARCHAR(255) NOT NULL DEFAULT '',
    status          VARCHAR(50)  NOT NULL DEFAULT 'active',
    alert_mode      VARCHAR(50)  NOT NULL DEFAULT 'none',
    linked_alert_id UUID         REFERENCES alerts(id) ON DELETE SET NULL,
    error_message   TEXT         NOT NULL DEFAULT '',
    created_by      VARCHAR(255) NOT NULL DEFAULT '',
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    -- One-time historical backfill state (the live MV is forward-only).
    backfill_status     VARCHAR(20) NOT NULL DEFAULT 'none', -- none|running|completed|failed|cancelled
    backfill_window     VARCHAR(10) NOT NULL DEFAULT '',      -- 24h|7d|30d|90d
    backfill_total      INT         NOT NULL DEFAULT 0,       -- total day-chunks
    backfill_done       INT         NOT NULL DEFAULT 0,       -- completed day-chunks
    backfill_anchor     TIMESTAMP,                            -- ingest_timestamp dedup boundary vs the MV
    backfill_started_at TIMESTAMP,
    backfill_from       TIMESTAMP,                            -- event-time range [from, to) the backfill covers
    backfill_to         TIMESTAMP,
    backfill_error      TEXT        NOT NULL DEFAULT '',
    CONSTRAINT chk_model_scope CHECK (
        (fractal_id IS NOT NULL AND prism_id IS NULL) OR
        (fractal_id IS NULL AND prism_id IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_analytics_models_fractal ON analytics_models(fractal_id);
CREATE INDEX IF NOT EXISTS idx_analytics_models_prism   ON analytics_models(prism_id);

-- Defensive: backfill columns for installs created before backfill support.
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_status     VARCHAR(20) NOT NULL DEFAULT 'none';
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_window     VARCHAR(10) NOT NULL DEFAULT '';
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_total      INT         NOT NULL DEFAULT 0;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_done       INT         NOT NULL DEFAULT 0;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_anchor     TIMESTAMP;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_started_at TIMESTAMP;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_error      TEXT        NOT NULL DEFAULT '';
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_from       TIMESTAMP;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS backfill_to         TIMESTAMP;
UPDATE analytics_models
   SET backfill_to = backfill_started_at,
       backfill_from = backfill_started_at - CASE backfill_window
           WHEN '24h' THEN INTERVAL '1 day' WHEN '7d' THEN INTERVAL '7 days'
           WHEN '30d' THEN INTERVAL '30 days' WHEN '90d' THEN INTERVAL '90 days' END
 WHERE backfill_from IS NULL AND backfill_started_at IS NOT NULL
   AND backfill_window IN ('24h', '7d', '30d', '90d');
-- Scheduled (network) models: the background scorer's per-model rescore cursor.
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS last_scored_at      TIMESTAMPTZ;
-- The latest completed scoring pass; findings read only the pairs scored since.
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS scored_pass_at      TIMESTAMPTZ;
-- How far into logs.ingest_timestamp a model's state has been maintained. The
-- scheduled maintainer reads (state_watermark, cutoff] each cycle; NULL means the
-- model has never run and starts from its creation time.
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS state_watermark     TIMESTAMPTZ;
-- A network model's Score range runs as a background job. queued_at identifies a
-- run: its progress and result writes match on it, so a cancelled or replaced
-- run writes nothing more.
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_status    VARCHAR(20) NOT NULL DEFAULT 'none';
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_from      TIMESTAMPTZ;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_to        TIMESTAMPTZ;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_queued_at TIMESTAMPTZ;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_phase     VARCHAR(20) NOT NULL DEFAULT '';
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_read      BIGINT      NOT NULL DEFAULT 0;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_total     BIGINT      NOT NULL DEFAULT 0;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_result    JSONB;
ALTER TABLE analytics_models ADD COLUMN IF NOT EXISTS score_range_error     TEXT        NOT NULL DEFAULT '';

-- ============================
-- Health Notifications
-- ============================

CREATE TABLE IF NOT EXISTS health_notifications (
    id                UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    notification_type VARCHAR(50)  NOT NULL,
    severity          VARCHAR(10)  NOT NULL DEFAULT 'info'
                          CHECK (severity IN ('info', 'warning', 'critical')),
    title             VARCHAR(255) NOT NULL,
    message           TEXT         NOT NULL DEFAULT '',
    created_at        TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_health_notif_created_at
    ON health_notifications (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_health_notif_type_created
    ON health_notifications (notification_type, created_at DESC);

CREATE TABLE IF NOT EXISTS notification_reads (
    username     VARCHAR(50) PRIMARY KEY REFERENCES users(username) ON DELETE CASCADE,
    last_read_at TIMESTAMP   NOT NULL DEFAULT NOW()
);

-- Iceberg SQL catalog tables (apache/iceberg-go), backing the archive sidecar.
-- Pre-created so the archiver runs with init_catalog_tables=false. Column layout
-- matches iceberg-go v0.6.0's SQL catalog exactly. Empty until archiving is
-- enabled; presence does not imply the feature is active.
CREATE TABLE IF NOT EXISTS iceberg_tables (
    catalog_name               VARCHAR NOT NULL,
    table_namespace            VARCHAR NOT NULL,
    table_name                 VARCHAR NOT NULL,
    iceberg_type               VARCHAR,
    metadata_location          VARCHAR,
    previous_metadata_location VARCHAR,
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
    catalog_name   VARCHAR NOT NULL,
    namespace      VARCHAR NOT NULL,
    property_key   VARCHAR NOT NULL,
    property_value VARCHAR,
    PRIMARY KEY (catalog_name, namespace, property_key)
);

-- Archive heartbeat/status (single row): the bifract-archiver updates this so the
-- admin UI can show last-commit time, sidecar liveness, archived fractal count,
-- and total object-storage footprint. Server reads; archiver is the sole writer.
CREATE TABLE IF NOT EXISTS archive_status (
    id             SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_commit_at TIMESTAMPTZ,
    fractal_count  INTEGER  NOT NULL DEFAULT 0,
    total_bytes    BIGINT   NOT NULL DEFAULT 0,
    total_records  BIGINT   NOT NULL DEFAULT 0
);
INSERT INTO archive_status (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- Archive maintenance status (single row): the bifract-archiver `maintain`
-- CronJob updates this after each pass, so the admin UI can show whether
-- compaction is running, keeping pace, or falling behind without requiring
-- kubectl logs. Distinct from archive_status (the always-on archiver's
-- liveness heartbeat): this is a periodic batch job's last-run summary, a
-- different freshness signal. Server reads it; the maintain CronJob is the
-- sole writer.
-- last_run_at is set only on a successful pass; last_attempt_at covers every
-- invocation (success, crash, or lock-contention skip) since that's what
-- staleness/liveness checks should key off -- a crashed or skipped run must
-- not look identical to "ran, nothing to do".
CREATE TABLE IF NOT EXISTS archive_maintain_status (
    id               SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_run_at      TIMESTAMPTZ,
    last_attempt_at  TIMESTAMPTZ,
    last_outcome     TEXT    NOT NULL DEFAULT 'never',
    last_error       TEXT,
    duration_ms      BIGINT  NOT NULL DEFAULT 0,
    tables_seen      INTEGER NOT NULL DEFAULT 0,
    compacted        INTEGER NOT NULL DEFAULT 0,
    groups_failed    INTEGER NOT NULL DEFAULT 0,
    expired          INTEGER NOT NULL DEFAULT 0,
    candidate_bytes  BIGINT  NOT NULL DEFAULT 0,
    compacted_bytes  BIGINT  NOT NULL DEFAULT 0,
    -- "Run now": the admin UI sets run_requested_at (and the requesting user);
    -- the always-on maintain-loop atomically claims and clears it, then runs a
    -- pass out of the normal schedule. NULL = no pending request.
    run_requested_at TIMESTAMPTZ,
    run_requested_by TEXT
);
INSERT INTO archive_maintain_status (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
-- Defensive: ensure the run-now columns exist even if the table predates them.
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS run_requested_at TIMESTAMPTZ;
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS run_requested_by TEXT;
-- Lifecycle counters: expired archive partitions dropped, and unreferenced files reclaimed.
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS retention_tables  INTEGER NOT NULL DEFAULT 0;
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS retention_files   INTEGER NOT NULL DEFAULT 0;
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS orphans_deleted   INTEGER NOT NULL DEFAULT 0;
-- Orphan cleanup lists every file under each table location, so it runs on its own
-- (much longer) cadence than a maintain pass. This is its claim stamp.
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS last_orphan_sweep_at TIMESTAMPTZ;
-- Routine passes plan compaction over recent partitions only; this stamps the
-- occasional whole-table pass that catches anything left behind.
ALTER TABLE archive_maintain_status ADD COLUMN IF NOT EXISTS last_deep_compaction_at TIMESTAMPTZ;

-- Per-run history (bounded to the most recent rows by the writer, see
-- appendMaintainHistory) so the admin UI can show a trend across multiple
-- passes instead of only ever the single latest data point.
CREATE TABLE IF NOT EXISTS archive_maintain_history (
    id              BIGSERIAL PRIMARY KEY,
    ran_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    outcome         TEXT    NOT NULL,
    duration_ms     BIGINT  NOT NULL DEFAULT 0,
    tables_seen     INTEGER NOT NULL DEFAULT 0,
    compacted       INTEGER NOT NULL DEFAULT 0,
    groups_failed   INTEGER NOT NULL DEFAULT 0,
    expired         INTEGER NOT NULL DEFAULT 0,
    candidate_bytes BIGINT  NOT NULL DEFAULT 0,
    compacted_bytes BIGINT  NOT NULL DEFAULT 0,
    error           TEXT
);
CREATE INDEX IF NOT EXISTS archive_maintain_history_ran_at_idx ON archive_maintain_history (ran_at DESC);
ALTER TABLE archive_maintain_history ADD COLUMN IF NOT EXISTS retention_tables INTEGER NOT NULL DEFAULT 0;
ALTER TABLE archive_maintain_history ADD COLUMN IF NOT EXISTS retention_files  INTEGER NOT NULL DEFAULT 0;
ALTER TABLE archive_maintain_history ADD COLUMN IF NOT EXISTS orphans_deleted  INTEGER NOT NULL DEFAULT 0;

-- Async restore jobs: the admin UI enqueues one row per (fractal, window); the
-- bifract-archiver run process claims (FOR UPDATE SKIP LOCKED) and executes it,
-- replaying Iceberg data back into the ClickHouse logs table and streaming
-- progress back. Empty until an operator requests a restore.
--
-- from_ts/to_ts are an INGEST-time window (they match the archive's ingest_date
-- partition axis, so a restore reads exactly the partitions it needs), not an
-- event-time window. The job executes as one chunk per ingest day; cursor_ts is
-- the next unprocessed chunk boundary so a restore resumes after a crash or
-- cancel instead of replaying from the start.
CREATE TABLE IF NOT EXISTS archive_restore_jobs (
    id            BIGSERIAL PRIMARY KEY,
    batch_id      UUID NOT NULL,
    fractal_id    TEXT NOT NULL,
    target_fractal_id TEXT,
    mode          TEXT NOT NULL DEFAULT 'restore' CHECK (mode IN ('restore', 'reconcile')),
    from_ts       TIMESTAMPTZ NOT NULL,
    to_ts         TIMESTAMPTZ NOT NULL,
    dedup         BOOLEAN NOT NULL DEFAULT TRUE,
    status        TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'canceled')),
    target_rows   BIGINT NOT NULL DEFAULT 0,
    rows_restored BIGINT NOT NULL DEFAULT 0,
    cursor_ts     TIMESTAMPTZ,
    chunks_total  INTEGER NOT NULL DEFAULT 0,
    chunks_done   INTEGER NOT NULL DEFAULT 0,
    error         TEXT,
    requested_by  TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
ALTER TABLE archive_restore_jobs ADD COLUMN IF NOT EXISTS cursor_ts    TIMESTAMPTZ;
ALTER TABLE archive_restore_jobs ADD COLUMN IF NOT EXISTS chunks_total INTEGER NOT NULL DEFAULT 0;
ALTER TABLE archive_restore_jobs ADD COLUMN IF NOT EXISTS chunks_done  INTEGER NOT NULL DEFAULT 0;
-- Destination fractal for the restored rows. NULL = same as fractal_id (a
-- self-restore); a value routes the archive read from fractal_id into a
-- different, typically no-retention, fractal.
ALTER TABLE archive_restore_jobs ADD COLUMN IF NOT EXISTS target_fractal_id TEXT;
CREATE INDEX IF NOT EXISTS idx_archive_restore_jobs_pending
    ON archive_restore_jobs (created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_archive_restore_jobs_created
    ON archive_restore_jobs (created_at DESC);
-- Serves the job-admission running-count, which runs under a global claim lock.
CREATE INDEX IF NOT EXISTS idx_archive_restore_jobs_running
    ON archive_restore_jobs (id) WHERE status = 'running';

-- Async Recall search jobs (per-fractal BQL search over the Iceberg archive).
-- The archiver claims and executes; results are bounded JSONB, aged out by the
-- server's hourly cleanup. See migration 037_archive_search_jobs.sql.
CREATE TABLE IF NOT EXISTS archive_search_jobs (
    id            BIGSERIAL PRIMARY KEY,
    fractal_id    TEXT NOT NULL,
    query         TEXT NOT NULL,
    from_ts       TIMESTAMPTZ NOT NULL,
    to_ts         TIMESTAMPTZ NOT NULL,
    max_rows      INTEGER NOT NULL DEFAULT 1000,
    status        TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'canceled')),
    row_count     BIGINT NOT NULL DEFAULT 0,
    is_aggregated BOOLEAN NOT NULL DEFAULT FALSE,
    limit_hit     BOOLEAN NOT NULL DEFAULT FALSE,
    field_order   JSONB,
    results       JSONB,
    error         TEXT,
    requested_by  TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Scan cost, so a Recall that times out can say how much it read before it did.
ALTER TABLE archive_search_jobs ADD COLUMN IF NOT EXISTS read_rows  BIGINT NOT NULL DEFAULT 0;
ALTER TABLE archive_search_jobs ADD COLUMN IF NOT EXISTS read_bytes BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_archive_search_jobs_pending
    ON archive_search_jobs (created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_archive_search_jobs_fractal
    ON archive_search_jobs (fractal_id, created_at DESC);
-- Serves the job-admission running-count, which runs under a global claim lock.
CREATE INDEX IF NOT EXISTS idx_archive_search_jobs_running
    ON archive_search_jobs (id) WHERE status = 'running';

-- Archive completeness: hot-store vs archive row counts per (fractal, ingest
-- day). The archive spool is pod-local, so an ingest pod replaced while holding
-- un-archived data leaves a hole that reconcile cannot heal (it only restores
-- ClickHouse FROM Iceberg). ch_count > ice_count on a sealed day is that hole.
-- Written by the maintain pass; read by the admin UI.
CREATE TABLE IF NOT EXISTS archive_completeness (
    fractal_id  TEXT NOT NULL,
    ingest_day  DATE NOT NULL,
    ch_count    BIGINT NOT NULL DEFAULT 0,
    ice_count   BIGINT NOT NULL DEFAULT 0,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (fractal_id, ingest_day)
);
CREATE INDEX IF NOT EXISTS idx_archive_completeness_day
    ON archive_completeness (ingest_day DESC);
CREATE INDEX IF NOT EXISTS idx_archive_completeness_gaps
    ON archive_completeness (ingest_day DESC) WHERE ch_count > ice_count;


-- Alert review subsystem. These four tables carry foreign keys to fractals and
-- prisms, so they must be created after both. The app applies this file as a
-- single multi-statement query, which Postgres runs in one implicit transaction:
-- a forward reference here does not degrade, it rolls back the entire schema and
-- leaves a fresh install with no tables at all.
-- Policy checks on an alert definition, scoped like the alerts they judge. A rule is
-- field/operator/value rather than a script, so a CI-style gate needs no language to
-- author or parse. Feed-managed alerts are exempt: their definitions come from upstream.
CREATE TABLE IF NOT EXISTS alert_policies (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id   UUID REFERENCES prisms(id) ON DELETE CASCADE,
    field      TEXT NOT NULL,
    operator   TEXT NOT NULL,
    value      TEXT NOT NULL DEFAULT '',
    message    TEXT NOT NULL DEFAULT '',
    severity   VARCHAR(10) NOT NULL DEFAULT 'warn' CHECK (severity IN ('warn', 'block')),
    enabled    BOOLEAN NOT NULL DEFAULT true,
    position   INTEGER NOT NULL DEFAULT 0,
    created_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE alert_policies ADD COLUMN IF NOT EXISTS prism_id UUID REFERENCES prisms(id) ON DELETE CASCADE;
ALTER TABLE alert_policies ALTER COLUMN fractal_id DROP NOT NULL;
ALTER TABLE alert_policies DROP CONSTRAINT IF EXISTS alert_policies_scope_check;
ALTER TABLE alert_policies ADD CONSTRAINT alert_policies_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_alert_policies_fractal ON alert_policies(fractal_id, position) WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_alert_policies_prism ON alert_policies(prism_id, position) WHERE prism_id IS NOT NULL;

-- Review gate: proposals held apart from the alerts they change, scoped like them.
CREATE TABLE IF NOT EXISTS alert_gate_config (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id   UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id     UUID REFERENCES prisms(id) ON DELETE CASCADE,
    enabled      BOOLEAN NOT NULL DEFAULT false,
    min_approvals INTEGER NOT NULL DEFAULT 1 CHECK (min_approvals >= 1),
    -- Self approval is an admin privilege, and configurable even for them.
    allow_self_approval BOOLEAN NOT NULL DEFAULT true,
    updated_by   VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    updated_at   TIMESTAMP NOT NULL DEFAULT NOW()
);
ALTER TABLE alert_gate_config DROP CONSTRAINT IF EXISTS alert_gate_config_scope_check;
ALTER TABLE alert_gate_config ADD CONSTRAINT alert_gate_config_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_gate_config_fractal ON alert_gate_config(fractal_id) WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_gate_config_prism ON alert_gate_config(prism_id) WHERE prism_id IS NOT NULL;

-- Settings a new alert takes when it leaves them unset. Keys absent from settings
-- fall back to the built-in defaults.
CREATE TABLE IF NOT EXISTS alert_defaults (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id   UUID REFERENCES prisms(id) ON DELETE CASCADE,
    settings   JSONB NOT NULL DEFAULT '{}',
    updated_by VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT alert_defaults_scope_check CHECK (
        (fractal_id IS NOT NULL AND prism_id IS NULL) OR
        (fractal_id IS NULL AND prism_id IS NOT NULL)
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_defaults_fractal ON alert_defaults(fractal_id) WHERE fractal_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_defaults_prism ON alert_defaults(prism_id) WHERE prism_id IS NOT NULL;

-- A proposal. content holds the proposed definition for create and update, and is null
-- for a delete. base_hash records the head revision it was written against, so a
-- proposal that went stale while it sat open is refused rather than silently clobbering
-- whatever landed in the meantime.
CREATE TABLE IF NOT EXISTS alert_change_requests (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fractal_id   UUID REFERENCES fractals(id) ON DELETE CASCADE,
    prism_id     UUID REFERENCES prisms(id) ON DELETE CASCADE,
    alert_id     UUID REFERENCES alerts(id) ON DELETE CASCADE,
    kind         VARCHAR(10) NOT NULL CHECK (kind IN ('create', 'update', 'delete')),
    status       VARCHAR(20) NOT NULL DEFAULT 'open'
                 CHECK (status IN ('draft', 'open', 'changes_requested', 'merged', 'discarded')),
    title        TEXT NOT NULL DEFAULT '',
    summary      TEXT NOT NULL DEFAULT '',
    content      JSONB,
    tests        JSONB,
    content_hash CHAR(64) NOT NULL DEFAULT '',
    base_hash    CHAR(64) NOT NULL DEFAULT '',
    created_by   VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    author_label TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    merged_at    TIMESTAMP,
    merged_by    VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL
);
ALTER TABLE alert_change_requests DROP CONSTRAINT IF EXISTS alert_change_requests_scope_check;
ALTER TABLE alert_change_requests ADD CONSTRAINT alert_change_requests_scope_check CHECK (
    (fractal_id IS NOT NULL AND prism_id IS NULL) OR
    (fractal_id IS NULL AND prism_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_alert_cr_fractal ON alert_change_requests(fractal_id, status, updated_at DESC) WHERE fractal_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_alert_cr_prism ON alert_change_requests(prism_id, status, updated_at DESC) WHERE prism_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_alert_cr_alert ON alert_change_requests(alert_id) WHERE alert_id IS NOT NULL;
ALTER TABLE alert_change_requests DROP CONSTRAINT IF EXISTS alert_change_requests_status_check;
ALTER TABLE alert_change_requests ADD CONSTRAINT alert_change_requests_status_check
    CHECK (status IN ('draft', 'open', 'changes_requested', 'merged', 'discarded'));
CREATE UNIQUE INDEX IF NOT EXISTS idx_alert_cr_draft_per_alert
    ON alert_change_requests(created_by, alert_id) WHERE status = 'draft' AND alert_id IS NOT NULL;
ALTER TABLE alert_change_requests ADD COLUMN IF NOT EXISTS test_result JSONB;
ALTER TABLE alert_change_requests ADD COLUMN IF NOT EXISTS test_result_hash CHAR(64) NOT NULL DEFAULT '';
ALTER TABLE alert_change_requests DROP CONSTRAINT IF EXISTS alert_change_requests_kind_check;
ALTER TABLE alert_change_requests ADD CONSTRAINT alert_change_requests_kind_check
    CHECK (kind IN ('create', 'update', 'delete', 'actions'));

-- Reviews, approvals and rejections alike. content_hash records what was actually
-- reviewed: an approval stops counting the moment the proposal is edited, which is the
-- property that keeps the gate from being decorative.
CREATE TABLE IF NOT EXISTS alert_change_reviews (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    change_request_id UUID NOT NULL REFERENCES alert_change_requests(id) ON DELETE CASCADE,
    reviewer          VARCHAR(50) REFERENCES users(username) ON DELETE SET NULL,
    reviewer_label    TEXT NOT NULL DEFAULT '',
    decision          VARCHAR(10) NOT NULL CHECK (decision IN ('approve', 'reject')),
    comment           TEXT NOT NULL DEFAULT '',
    content_hash      CHAR(64) NOT NULL DEFAULT '',
    created_at        TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_alert_change_reviews_cr ON alert_change_reviews(change_request_id, created_at);

-- Exchange dataset imports, one per fractal. The app claims a pending row, or one
-- whose updated_at heartbeat has gone stale, and restarts it from the beginning.
-- A held row waits for its fractal's content to be added.
CREATE TABLE IF NOT EXISTS dataset_imports (
    id           BIGSERIAL PRIMARY KEY,
    dataset_id   TEXT NOT NULL,
    fractal_id   UUID NOT NULL UNIQUE REFERENCES fractals(id) ON DELETE CASCADE,
    url          TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    bytes_total  BIGINT NOT NULL,
    logs_total   BIGINT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('held', 'pending', 'downloading', 'importing', 'scoring', 'succeeded', 'failed')),
    bytes_done   BIGINT NOT NULL DEFAULT 0,
    logs_done    BIGINT NOT NULL DEFAULT 0,
    error        TEXT NOT NULL DEFAULT '',
    warning      TEXT NOT NULL DEFAULT '',
    requested_by TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Upgrades from v0.0.9, whose table predates held, scoring and warning.
ALTER TABLE dataset_imports ADD COLUMN IF NOT EXISTS warning TEXT NOT NULL DEFAULT '';
ALTER TABLE dataset_imports DROP CONSTRAINT IF EXISTS dataset_imports_status_check;
ALTER TABLE dataset_imports ADD CONSTRAINT dataset_imports_status_check
    CHECK (status IN ('held', 'pending', 'downloading', 'importing', 'scoring', 'succeeded', 'failed'));
DROP INDEX IF EXISTS idx_dataset_imports_open;
CREATE INDEX idx_dataset_imports_open
    ON dataset_imports (updated_at) WHERE status IN ('pending', 'downloading', 'importing', 'scoring');
