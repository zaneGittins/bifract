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
