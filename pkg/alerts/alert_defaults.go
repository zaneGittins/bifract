package alerts

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"bifract/pkg/storage"
)

// AlertDefaults are the settings a scope gives a new alert that leaves them unset. A
// nil field is unset here too, so the built-in default applies. Existing alerts and
// feed alerts never read them.
type AlertDefaults struct {
	Severity            *Severity `json:"severity,omitempty"`
	ThrottleTimeSeconds *int      `json:"throttle_time_seconds,omitempty"`
	ThrottleField       *string   `json:"throttle_field,omitempty"`
	MaxEventLagSeconds  *int      `json:"max_event_lag_seconds,omitempty"`
}

// normalize drops values that mean "nothing chosen", so storage stays canonical.
func (d *AlertDefaults) normalize() {
	if d.Severity != nil && *d.Severity == "" {
		d.Severity = nil
	}
	if d.ThrottleField != nil {
		if trimmed := strings.TrimSpace(*d.ThrottleField); trimmed == "" {
			d.ThrottleField = nil
		} else {
			d.ThrottleField = &trimmed
		}
	}
}

// Validate holds each default to the rule its alert field is held to.
func (d AlertDefaults) Validate() error {
	if d.Severity != nil {
		if err := validateSeverity(string(*d.Severity)); err != nil {
			return err
		}
	}
	if d.ThrottleTimeSeconds != nil {
		if err := validateThrottleTime(*d.ThrottleTimeSeconds); err != nil {
			return err
		}
	}
	if d.ThrottleField != nil {
		if err := validateThrottleField(*d.ThrottleField); err != nil {
			return err
		}
	}
	if d.MaxEventLagSeconds != nil {
		if err := validateMaxEventLag(*d.MaxEventLagSeconds); err != nil {
			return err
		}
	}
	return nil
}

// fill sets what the request left unset. Throttle is one setting: a caller that chose
// either half chose both, so a default never pairs with half of theirs.
func (d AlertDefaults) fill(req *AlertUpdateRequest) {
	if req.Severity == "" && d.Severity != nil {
		req.Severity = *d.Severity
	}
	if req.ThrottleTimeSeconds == nil && req.ThrottleField == nil {
		req.ThrottleTimeSeconds = copyPtr(d.ThrottleTimeSeconds)
		req.ThrottleField = copyPtr(d.ThrottleField)
	}
	if req.MaxEventLagSeconds == nil {
		req.MaxEventLagSeconds = copyPtr(d.MaxEventLagSeconds)
	}
}

// fillContent applies the defaults to a proposed definition, given which of its
// fields the caller actually sent. A definition holds plain values, so presence has
// to come from the request rather than from the content.
func (d AlertDefaults) fillContent(c *RevisionContent, sent AlertDefaults) {
	req := c.ToUpdateRequest(false)
	if sent.ThrottleTimeSeconds == nil && sent.ThrottleField == nil {
		req.ThrottleTimeSeconds, req.ThrottleField = nil, nil
	}
	if sent.MaxEventLagSeconds == nil {
		req.MaxEventLagSeconds = nil
	}
	d.fill(&req)
	*c = revisionContentFromRequest(req, c.AlertType, string(req.Severity))
}

// AlertDefaultsFor returns a scope's defaults, empty when it has none.
func (m *Manager) AlertDefaultsFor(ctx context.Context, fractalID, prismID string) (AlertDefaults, error) {
	var d AlertDefaults
	column, scopeID := policyScope(fractalID, prismID)
	if scopeID == "" {
		return d, nil
	}

	var raw []byte
	err := m.pg.QueryRow(ctx, fmt.Sprintf("SELECT settings FROM alert_defaults WHERE %s = $1", column), scopeID).Scan(&raw)
	if err == sql.ErrNoRows {
		return d, nil
	}
	if err != nil {
		return d, fmt.Errorf("load alert defaults: %w", err)
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return AlertDefaults{}, fmt.Errorf("decode alert defaults: %w", err)
	}
	return d, nil
}

// SaveAlertDefaults replaces a scope's defaults.
func (m *Manager) SaveAlertDefaults(ctx context.Context, fractalID, prismID string, d AlertDefaults, username string) (AlertDefaults, error) {
	d.normalize()
	if err := d.Validate(); err != nil {
		return d, err
	}
	column, scopeID := policyScope(fractalID, prismID)
	if scopeID == "" {
		return d, fmt.Errorf("%w: alert defaults are configured per fractal or per prism", ErrInvalidAlert)
	}

	raw, err := json.Marshal(d)
	if err != nil {
		return d, fmt.Errorf("encode alert defaults: %w", err)
	}
	if _, err := m.pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO alert_defaults (%s, settings, updated_by, updated_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (%s) WHERE %s IS NOT NULL
		DO UPDATE SET settings = EXCLUDED.settings, updated_by = EXCLUDED.updated_by, updated_at = NOW()`,
		column, column, column),
		scopeID, raw, storage.NullableUser(username),
	); err != nil {
		return d, fmt.Errorf("save alert defaults: %w", err)
	}
	return d, nil
}

// applyAlertDefaults fills a new alert's unset settings from its scope.
func (m *Manager) applyAlertDefaults(ctx context.Context, req *AlertUpdateRequest, fractalID, prismID string) error {
	d, err := m.AlertDefaultsFor(ctx, fractalID, prismID)
	if err != nil {
		return err
	}
	d.fill(req)
	return nil
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func copyPtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}
