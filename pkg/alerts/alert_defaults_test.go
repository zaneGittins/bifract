package alerts

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"bifract/internal/fakedb"
	"bifract/pkg/models"
)

const sqlAlertDefaults = "FROM alert_defaults"

// socDefaults is a scope that wants new rules low, throttled per host and blind to
// logs more than ten minutes late.
func socDefaults() AlertDefaults {
	return AlertDefaults{Severity: new(SeverityLow), ThrottleTimeSeconds: new(3600), ThrottleField: new("host"), MaxEventLagSeconds: new(600)}
}

func defaultsRow(t *testing.T, d AlertDefaults) fakedb.PGResult {
	t.Helper()
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return fakedb.Row(raw)
}

// insertSettings reads the defaultable columns off the alert insert.
func insertSettings(t *testing.T, pg *pgFake) (throttle int64, field string, lag int64, severity string) {
	t.Helper()
	ins := pg.args(sqlInsertAlert)
	if len(ins) != 1 {
		t.Fatalf("inserts = %d", len(ins))
	}
	return ins[0][5].(int64), ins[0][6].(string), ins[0][7].(int64), ins[0][10].(string)
}

func TestAlertDefaultsValidateReusesFieldRules(t *testing.T) {
	cases := []struct {
		name string
		d    AlertDefaults
		want string
	}{
		{"all set", socDefaults(), ""},
		{"none set", AlertDefaults{}, ""},
		{"zero is a real choice", AlertDefaults{ThrottleTimeSeconds: new(0), MaxEventLagSeconds: new(0)}, ""},
		{"unknown severity", AlertDefaults{Severity: new(Severity("urgent"))}, "unknown severity"},
		{"negative throttle", AlertDefaults{ThrottleTimeSeconds: new(-1)}, "throttle time cannot be negative"},
		{"bad throttle field", AlertDefaults{ThrottleField: new("user name")}, "throttle field"},
		{"negative lag", AlertDefaults{MaxEventLagSeconds: new(-5)}, "max event lag cannot be negative"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.d.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("err = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, ErrInvalidAlert) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// The same bounds hold on the alert itself, so a default can never be something an
// author could not have typed.
func TestDefinitionRefusesNegativeThrottle(t *testing.T) {
	_, err := validateDefinition(RevisionContent{QueryString: `a=1`, ThrottleTimeSeconds: -1})
	if err == nil || !strings.Contains(err.Error(), "throttle time cannot be negative") {
		t.Fatalf("err = %v", err)
	}
}

func TestAlertDefaultsFill(t *testing.T) {
	t.Run("unset takes the default", func(t *testing.T) {
		req := AlertUpdateRequest{}
		socDefaults().fill(&req)
		if req.Severity != SeverityLow || deref(req.ThrottleTimeSeconds) != 3600 || deref(req.ThrottleField) != "host" || deref(req.MaxEventLagSeconds) != 600 {
			t.Errorf("req = %+v", req)
		}
	})
	t.Run("an explicit zero is kept", func(t *testing.T) {
		req := AlertUpdateRequest{ThrottleTimeSeconds: new(0), MaxEventLagSeconds: new(0), Severity: SeverityHigh}
		socDefaults().fill(&req)
		if req.Severity != SeverityHigh || deref(req.ThrottleTimeSeconds) != 0 || req.ThrottleField != nil || deref(req.MaxEventLagSeconds) != 0 {
			t.Errorf("req = %+v", req)
		}
	})
	t.Run("half a throttle is the caller's whole throttle", func(t *testing.T) {
		req := AlertUpdateRequest{ThrottleField: new("user")}
		socDefaults().fill(&req)
		if req.ThrottleTimeSeconds != nil || deref(req.ThrottleField) != "user" {
			t.Errorf("req = %+v", req)
		}
	})
	t.Run("no defaults change nothing", func(t *testing.T) {
		req := AlertUpdateRequest{}
		AlertDefaults{}.fill(&req)
		if req.Severity != "" || req.ThrottleTimeSeconds != nil || req.ThrottleField != nil || req.MaxEventLagSeconds != nil {
			t.Errorf("req = %+v", req)
		}
	})
	t.Run("the filled request does not alias the defaults", func(t *testing.T) {
		d := socDefaults()
		req := AlertUpdateRequest{}
		d.fill(&req)
		*req.MaxEventLagSeconds = 1
		if *d.MaxEventLagSeconds != 600 {
			t.Error("editing a request changed the defaults")
		}
	})
}

func TestAlertDefaultsStore(t *testing.T) {
	ctx := context.Background()

	t.Run("a scope with none reads empty", func(t *testing.T) {
		m, _ := newTestManager(t)
		d, err := m.AlertDefaultsFor(ctx, "f1", "")
		if err != nil || d != (AlertDefaults{}) {
			t.Fatalf("d = %+v err = %v", d, err)
		}
	})
	t.Run("reads the fractal's row", func(t *testing.T) {
		m, pg := newTestManager(t)
		pg.answer(sqlAlertDefaults, defaultsRow(t, socDefaults()))
		d, err := m.AlertDefaultsFor(ctx, "f1", "")
		if err != nil || deref(d.MaxEventLagSeconds) != 600 || deref(d.Severity) != SeverityLow {
			t.Fatalf("d = %+v err = %v", d, err)
		}
		call := pg.Matching(sqlAlertDefaults)[0]
		if !strings.Contains(call.Query, "fractal_id = $1") || call.Args[0] != "f1" {
			t.Errorf("query %q args %v", call.Query, call.Args)
		}
	})
	t.Run("a prism reads its own row, not a member fractal's", func(t *testing.T) {
		m, pg := newTestManager(t)
		if _, err := m.AlertDefaultsFor(ctx, "", "p1"); err != nil {
			t.Fatal(err)
		}
		call := pg.Matching(sqlAlertDefaults)[0]
		if !strings.Contains(call.Query, "prism_id = $1") || call.Args[0] != "p1" {
			t.Errorf("query %q args %v", call.Query, call.Args)
		}
	})
	t.Run("no scope reads nothing", func(t *testing.T) {
		m, pg := newTestManager(t)
		if d, err := m.AlertDefaultsFor(ctx, "", ""); err != nil || d != (AlertDefaults{}) {
			t.Fatalf("d = %+v err = %v", d, err)
		}
		if len(pg.Matching(sqlAlertDefaults)) != 0 {
			t.Error("queried without a scope")
		}
	})
	t.Run("a read failure surfaces", func(t *testing.T) {
		m, pg := newTestManager(t)
		pg.answer(sqlAlertDefaults, fakedb.PGResult{Err: errors.New("down")})
		if _, err := m.AlertDefaultsFor(ctx, "f1", ""); err == nil {
			t.Fatal("want an error")
		}
	})
	t.Run("saves canonical settings upserted per scope", func(t *testing.T) {
		m, pg := newTestManager(t)
		saved, err := m.SaveAlertDefaults(ctx, "", "p1", AlertDefaults{Severity: new(Severity("")), ThrottleField: new("  host "), MaxEventLagSeconds: new(0)}, "alice")
		if err != nil {
			t.Fatal(err)
		}
		if saved.Severity != nil || deref(saved.ThrottleField) != "host" || deref(saved.MaxEventLagSeconds) != 0 {
			t.Errorf("saved = %+v", saved)
		}
		call := pg.Matching("INSERT INTO alert_defaults")[0]
		if !strings.Contains(call.Query, "(prism_id, settings") || !strings.Contains(call.Query, "ON CONFLICT (prism_id)") {
			t.Errorf("query = %s", call.Query)
		}
		if call.Args[0] != "p1" || string(call.Args[1].([]byte)) != `{"throttle_field":"host","max_event_lag_seconds":0}` || call.Args[2] != "alice" {
			t.Errorf("args = %v", call.Args)
		}
	})
	t.Run("refuses an invalid default without writing", func(t *testing.T) {
		m, pg := newTestManager(t)
		if _, err := m.SaveAlertDefaults(ctx, "f1", "", AlertDefaults{MaxEventLagSeconds: new(-1)}, "alice"); !errors.Is(err, ErrInvalidAlert) {
			t.Fatalf("err = %v", err)
		}
		if _, err := m.SaveAlertDefaults(ctx, "", "", AlertDefaults{}, "alice"); !errors.Is(err, ErrInvalidAlert) {
			t.Fatalf("no scope: err = %v", err)
		}
		if len(pg.Matching("INSERT INTO alert_defaults")) != 0 {
			t.Error("an invalid default was written")
		}
	})
}

func createFixture(t *testing.T, d *AlertDefaults) (*Manager, *pgFake) {
	t.Helper()
	m, pg := newTestManager(t)
	if d != nil {
		pg.answer(sqlAlertDefaults, defaultsRow(t, *d))
	}
	pg.answer(sqlInsertAlert, fakedb.Row("new-id"))
	pg.answer(sqlGetAlert, fakedb.RowsOf(alertSpec{ID: "new-id", Name: "n", FractalID: "f1"}.getRow()))
	return m, pg
}

func TestCreateAlertAppliesScopeDefaults(t *testing.T) {
	ctx := context.Background()
	d := socDefaults()

	t.Run("unset settings take the scope's defaults", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		if _, err := m.CreateAlert(ctx, AlertCreateRequest{Name: "n", QueryString: `a=1`}, "alice", "f1", ""); err != nil {
			t.Fatal(err)
		}
		throttle, field, lag, severity := insertSettings(t, pg)
		if throttle != 3600 || field != "host" || lag != 600 || severity != "low" {
			t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
		}
		var stored RevisionContent
		if err := json.Unmarshal(pg.args(sqlRevisionInsert)[0][2].([]byte), &stored); err != nil || stored.MaxEventLagSeconds != 600 {
			t.Errorf("revision 1 must record the defaulted definition: %+v (%v)", stored, err)
		}
	})
	t.Run("explicit values, zero included, win", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		req := AlertCreateRequest{Name: "n", QueryString: `a=1`, Severity: SeverityHigh,
			ThrottleTimeSeconds: new(0), ThrottleField: new(""), MaxEventLagSeconds: new(0)}
		if _, err := m.CreateAlert(ctx, req, "alice", "f1", ""); err != nil {
			t.Fatal(err)
		}
		throttle, field, lag, severity := insertSettings(t, pg)
		if throttle != 0 || field != "" || lag != 0 || severity != "high" {
			t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
		}
	})
	t.Run("no defaults keeps the built-in ones", func(t *testing.T) {
		m, pg := createFixture(t, nil)
		if _, err := m.CreateAlert(ctx, AlertCreateRequest{Name: "n", QueryString: `a=1`}, "alice", "f1", ""); err != nil {
			t.Fatal(err)
		}
		throttle, field, lag, severity := insertSettings(t, pg)
		if throttle != 0 || field != "" || lag != 0 || severity != "medium" {
			t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
		}
	})
	t.Run("a prism alert reads the prism's defaults", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		if _, err := m.CreateAlert(ctx, AlertCreateRequest{Name: "n", QueryString: `a=1`}, "alice", "", "p1"); err != nil {
			t.Fatal(err)
		}
		if args := pg.args(sqlAlertDefaults)[0]; args[0] != "p1" {
			t.Errorf("defaults read for %v", args)
		}
	})
	t.Run("a policy judges the defaulted definition", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		pg.answer(sqlPolicies, fakedb.RowsOf([]driver.Value{"p1", "max_event_lag_seconds", "lte", "60", "keep the lag short", PolicyBlock, true, int64(0)}))
		_, err := m.CreateAlert(ctx, AlertCreateRequest{Name: "n", QueryString: `a=1`}, "alice", "f1", "")
		var blocked *PolicyBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("an unreadable defaults row stops the create", func(t *testing.T) {
		m, pg := createFixture(t, nil)
		pg.answer(sqlAlertDefaults, fakedb.PGResult{Err: errors.New("down")})
		if _, err := m.CreateAlert(ctx, AlertCreateRequest{Name: "n", QueryString: `a=1`}, "alice", "f1", ""); err == nil {
			t.Fatal("want an error")
		}
		if len(pg.Matching(sqlInsertAlert)) != 0 {
			t.Error("created without knowing the defaults")
		}
	})
}

func TestCreateAlertHandlerDistinguishesUnsetFromZero(t *testing.T) {
	create := func(h *Handler) http.HandlerFunc { return h.HandleCreateAlert }
	d := socDefaults()

	h, pg := newDBHandler(t)
	pg.answer(sqlAlertDefaults, defaultsRow(t, d))
	pg.answer(sqlInsertAlert, fakedb.Row("new-id"))
	pg.answer(sqlGetAlert, fakedb.RowsOf(alertSpec{ID: "new-id", Name: "n", FractalID: "f1"}.getRow()))

	expect(t, serve(h, create, hcall{as: analyst, method: "POST", body: `{"name":"n","query_string":"a=1"}`}), 200, "")
	expect(t, serve(h, create, hcall{as: analyst, method: "POST",
		body: `{"name":"n","query_string":"a=1","throttle_time_seconds":0,"throttle_field":"","max_event_lag_seconds":0,"severity":"critical"}`}), 200, "")

	ins := pg.args(sqlInsertAlert)
	if len(ins) != 2 {
		t.Fatalf("inserts = %d", len(ins))
	}
	if ins[0][5] != int64(3600) || ins[0][6] != "host" || ins[0][7] != int64(600) || ins[0][10] != "low" {
		t.Errorf("omitted settings: %v", ins[0][5:11])
	}
	if ins[1][5] != int64(0) || ins[1][6] != "" || ins[1][7] != int64(0) || ins[1][10] != "critical" {
		t.Errorf("explicit settings: %v", ins[1][5:11])
	}
}

func TestImportsApplyScopeDefaults(t *testing.T) {
	ctx := context.Background()
	d := socDefaults()

	t.Run("an alert document leaves unset what it does not name", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		if _, err := m.ImportFromYAML(ctx, "name: n\nqueryString: a=1\nseverity: high\n", "alice", "f1", "", ""); err != nil {
			t.Fatal(err)
		}
		throttle, field, lag, severity := insertSettings(t, pg)
		if throttle != 3600 || field != "host" || lag != 600 || severity != "high" {
			t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
		}
	})
	t.Run("an explicit zero in the document is kept", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		doc := "name: n\nqueryString: a=1\nthrottleTimeSeconds: 0\nmaxEventLagSeconds: 0\n"
		if _, err := m.ImportFromYAML(ctx, doc, "alice", "f1", "", ""); err != nil {
			t.Fatal(err)
		}
		throttle, field, lag, severity := insertSettings(t, pg)
		if throttle != 0 || field != "" || lag != 0 || severity != "low" {
			t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
		}
	})
	t.Run("a Sigma rule without a level takes the default severity", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		doc := "title: Whoami\nlogsource:\n  product: windows\ndetection:\n  selection:\n    Image|endswith: '\\whoami.exe'\n  condition: selection\n"
		if _, err := m.ImportFromYAML(ctx, doc, "alice", "f1", "", ""); err != nil {
			t.Fatal(err)
		}
		throttle, _, lag, severity := insertSettings(t, pg)
		if throttle != 3600 || lag != 600 || severity != "low" {
			t.Errorf("throttle %d lag %d severity %q", throttle, lag, severity)
		}
	})
	t.Run("replacing a same-named alert ignores defaults", func(t *testing.T) {
		head := RevisionContent{Name: "n", QueryString: `a=1`, AlertType: "event", Severity: "medium"}
		head.canonicalize()
		m, pg := updateFixture(t, head, false)
		pg.answer(sqlAlertDefaults, defaultsRow(t, d))
		pg.answer("FROM alerts WHERE name = $1 AND feed_id IS NULL", fakedb.Row("a1"))
		if _, err := m.ImportFromYAML(ctx, "name: n\nqueryString: a=1\n", "alice", "f1", "", ""); err != nil {
			t.Fatal(err)
		}
		upd := pg.args("UPDATE alerts\n\t\tSET name = $2")
		if len(upd) != 1 || upd[0][5] != int64(0) || upd[0][15] != int64(0) || upd[0][9] != "medium" {
			t.Errorf("update args = %v", upd)
		}
	})
	t.Run("a proposed import carries the defaults for review", func(t *testing.T) {
		m, pg := newTestManager(t)
		newCRStore(t, pg)
		pg.answer(sqlAlertDefaults, defaultsRow(t, d))
		pg.answer("INSERT INTO alert_change_requests", fakedb.Row("cr1"))
		if _, err := m.ProposeFromYAML(ctx, "name: n\nqueryString: a=1\n", "s", "alice", "f1", "", ""); err != nil && !errors.Is(err, ErrChangeRequestNotFound) {
			t.Fatal(err)
		}
		var content RevisionContent
		if err := json.Unmarshal(pg.args("INSERT INTO alert_change_requests")[0][5].([]byte), &content); err != nil {
			t.Fatal(err)
		}
		if content.MaxEventLagSeconds != 600 || content.ThrottleTimeSeconds != 3600 || content.Severity != "low" {
			t.Errorf("content = %+v", content)
		}
	})
	t.Run("a model's linked alert takes the defaults", func(t *testing.T) {
		m, pg := createFixture(t, &d)
		if _, err := m.CreateLinkedAlert(ctx, models.LinkedAlertSpec{Name: "n", QueryString: `a=1`, Severity: "high", FractalID: "f1"}); err != nil {
			t.Fatal(err)
		}
		throttle, _, lag, severity := insertSettings(t, pg)
		if throttle != 3600 || lag != 600 || severity != "high" {
			t.Errorf("throttle %d lag %d severity %q", throttle, lag, severity)
		}
	})
}

func TestProposalsResolveDefaultsOnSubmitNotMerge(t *testing.T) {
	submit := func(h *Handler) http.HandlerFunc { return h.HandleSubmitChangeRequest }
	d := socDefaults()

	h, pg := newDBHandler(t)
	store := newCRStore(t, pg)
	pg.answer(sqlAlertDefaults, defaultsRow(t, d))
	pg.answer("INSERT INTO alert_change_requests", fakedb.Row("cr1"))
	store.add(crSpec{ID: "cr1", Kind: ChangeCreate, Status: ChangeOpen, Content: eventContent("n"), Author: "ana"}, "f1", "")

	expect(t, serve(h, submit, hcall{as: analyst, method: "POST", body: `{"kind":"create","title":"t","content":{"name":"n","query_string":"a=1"}}`}), 200, "")
	expect(t, serve(h, submit, hcall{as: analyst, method: "POST",
		body: `{"kind":"create","title":"t","content":{"name":"n","query_string":"a=1","severity":"high","throttle_time_seconds":0,"max_event_lag_seconds":0}}`}), 200, "")

	inserts := pg.args("INSERT INTO alert_change_requests")
	if len(inserts) != 2 {
		t.Fatalf("inserts = %d", len(inserts))
	}
	var omitted, explicit RevisionContent
	_ = json.Unmarshal(inserts[0][5].([]byte), &omitted)
	_ = json.Unmarshal(inserts[1][5].([]byte), &explicit)
	if omitted.Severity != "low" || omitted.ThrottleTimeSeconds != 3600 || omitted.ThrottleField != "host" || omitted.MaxEventLagSeconds != 600 {
		t.Errorf("omitted = %+v", omitted)
	}
	if explicit.Severity != "high" || explicit.ThrottleTimeSeconds != 0 || explicit.ThrottleField != "" || explicit.MaxEventLagSeconds != 0 {
		t.Errorf("explicit = %+v", explicit)
	}

	// Revising keeps what the author wrote.
	pg.answer("UPDATE alert_change_requests", fakedb.Affected(1))
	expect(t, serve(h, submit, hcall{as: caller{user: analyst.user, fractalRole: "analyst", fractal: "f1"}, method: "PUT", params: id("cr1"),
		body: `{"kind":"create","title":"t2","content":{"name":"n","query_string":"a=2"}}`}), 200, "")
	var revised RevisionContent
	_ = json.Unmarshal(pg.args("UPDATE alert_change_requests")[0][3].([]byte), &revised)
	if revised.MaxEventLagSeconds != 0 || revised.ThrottleTimeSeconds != 0 {
		t.Errorf("a revision took defaults: %+v", revised)
	}
}

// The reviewed definition is what gets written: a merge never folds in defaults set
// after the proposal was approved.
func TestMergeWritesTheReviewedDefinition(t *testing.T) {
	m, pg := newTestManager(t)
	store := newCRStore(t, pg)
	store.add(crSpec{ID: "cr1", Kind: ChangeCreate, Status: ChangeOpen, Content: eventContent("Approved"), Author: "alice"}, "f1", "")
	store.approve("cr1", "bob")
	pg.answer(sqlAlertDefaults, defaultsRow(t, socDefaults()))
	pg.answer(sqlInsertAlert, fakedb.Row("new-alert"))
	pg.answer(sqlGetAlert, fakedb.RowsOf(alertSpec{ID: "new-alert", Name: "Approved", FractalID: "f1"}.getRow()))

	if _, err := m.MergeChangeRequest(context.Background(), "cr1", "bob"); err != nil {
		t.Fatal(err)
	}
	throttle, field, lag, severity := insertSettings(t, pg)
	if throttle != 0 || field != "" || lag != 0 || severity != "high" {
		t.Errorf("throttle %d field %q lag %d severity %q", throttle, field, lag, severity)
	}
}

func TestAlertDefaultsHandlers(t *testing.T) {
	get := func(h *Handler) http.HandlerFunc { return h.HandleGetAlertDefaults }
	save := func(h *Handler) http.HandlerFunc { return h.HandleSaveAlertDefaults }

	h, pg := newDBHandler(t)
	expect(t, serve(h, get, hcall{as: viewer}), 200, `"data":{}`)
	pg.answer(sqlAlertDefaults, defaultsRow(t, socDefaults()))
	expect(t, serve(h, get, hcall{as: viewer}), 200, `"max_event_lag_seconds":600`)
	expect(t, serve(h, get, hcall{as: caller{user: viewer.user, fractal: "f1"}}), 403, "")

	expect(t, serve(h, save, hcall{as: analyst, method: "PUT", body: `{"max_event_lag_seconds":60}`}), 403, "")
	expect(t, serve(h, save, hcall{as: admin, method: "PUT", body: `{`}), 400, "")
	expect(t, serve(h, save, hcall{as: admin, method: "PUT", body: `{"max_event_lag_seconds":-1}`}), 400, "cannot be negative")
	expect(t, serve(h, save, hcall{as: admin, method: "PUT", body: `{"max_event_lag_seconds":60,"severity":"high"}`}), 200, `"max_event_lag_seconds":60`)

	pg.answer("INSERT INTO alert_defaults", fakedb.PGResult{Err: errors.New("down")})
	expect(t, serve(h, save, hcall{as: admin, method: "PUT", body: `{}`}), 500, "")
}
