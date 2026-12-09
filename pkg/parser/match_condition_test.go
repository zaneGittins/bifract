package parser

import (
	"strings"
	"testing"
	"time"
)

func matchConditionOpts() QueryOptions {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return QueryOptions{
		StartTime: start, EndTime: start.Add(24 * time.Hour), MaxRows: 100,
		DictionaryDatabase: "logs",
		Dictionaries:       map[string]map[string]string{"allow": {"ip": "lookup_allow"}},
	}
}

func matchConditionSQL(t *testing.T, query string) string {
	t.Helper()
	pipeline, err := ParseQuery(query)
	if err != nil {
		t.Fatalf("parse %s: %v", query, err)
	}
	sql, err := TranslateToSQL(pipeline, matchConditionOpts())
	if err != nil {
		t.Fatalf("translate %s: %v", query, err)
	}
	return sql
}

const allowHit = "dictHas('logs.lookup_allow', toString(fields.`src_ip`::String))"

// NOT match() keeps the rows whose value the lookup does not hold, and adds no
// columns: a miss has nothing to add.
func TestNotMatchKeepsRowsMissingFromTheLookup(t *testing.T) {
	for _, q := range []string{
		`* | NOT match(dict="allow", field=src_ip, column=ip)`,
		`* | !match(dict="allow", field=src_ip, column=ip)`,
		`NOT match(dict="allow", field=src_ip, column=ip)`,
		`user="bob" | NOT match(dict="allow", field=src_ip, column=ip)`,
	} {
		sql := matchConditionSQL(t, q)
		if !strings.Contains(sql, "NOT "+allowHit) && !strings.Contains(sql, "NOT ("+allowHit+")") {
			t.Errorf("%s: no negated membership test:\n%s", q, sql)
		}
		if strings.Contains(sql, " AS ip") {
			t.Errorf("%s: the condition form added a column:\n%s", q, sql)
		}
	}
}

// As an operand of AND or OR, match() is the same membership test.
func TestMatchAsConditionOperand(t *testing.T) {
	sql := matchConditionSQL(t, `* | NOT match(dict="allow", field=src_ip, column=ip) OR user="admin"`)
	if !strings.Contains(sql, allowHit) || !strings.Contains(sql, " OR ") {
		t.Fatalf("NOT match() OR ...: %s", sql)
	}
	sql = matchConditionSQL(t, `* | match(dict="allow", field=src_ip, column=ip) OR user="admin"`)
	if !strings.Contains(sql, allowHit) || strings.Contains(sql, "NOT "+allowHit) {
		t.Fatalf("match() OR ...: %s", sql)
	}
}

// The lookup is probed with the value an earlier command computed, as the step
// form does.
func TestNotMatchReadsAComputedField(t *testing.T) {
	sql := matchConditionSQL(t, `* | src_ip := lower(addr) | NOT match(dict="allow", field=src_ip, column=ip)`)
	if !strings.Contains(sql, "dictHas('logs.lookup_allow', toString(lower(") {
		t.Fatalf("the computed value was not probed:\n%s", sql)
	}
}

// After an aggregation the condition reads the grouped value: a renamed group key
// is probed as the output column, not as a log field.
func TestNotMatchAfterAggregation(t *testing.T) {
	sql := matchConditionSQL(t, `* | groupby(src_ip, function=count()) | ip2 := src_ip | NOT match(dict="allow", field=ip2, column=ip)`)
	if !strings.Contains(sql, "NOT (dictHas('logs.lookup_allow'") && !strings.Contains(sql, "NOT dictHas('logs.lookup_allow'") {
		t.Fatalf("no negated membership test:\n%s", sql)
	}
	if strings.Contains(sql, "fields.`ip2`") {
		t.Fatalf("the computed column was read as a log field:\n%s", sql)
	}
}

// The step form still enriches, and include= is still required there.
func TestMatchStepStillEnriches(t *testing.T) {
	sql := matchConditionSQL(t, `* | match(dict="allow", field=src_ip, column=ip, include=[ip])`)
	if !strings.Contains(sql, " AS ip") {
		t.Fatalf("the step form added no column:\n%s", sql)
	}
	if got := matchErr(t, `* | match(dict="allow", field=src_ip, column=ip)`, matchConditionOpts()); !strings.Contains(got, "include=") {
		t.Fatalf("step form without include=: %q", got)
	}
}

// Parameters that only shape the step form are rejected as a condition rather than
// silently ignored.
func TestMatchConditionRejectsStepParameters(t *testing.T) {
	for q, want := range map[string]string{
		`* | NOT match(dict="allow", field=src_ip, column=ip, include=[ip])`:             "include=",
		`* | NOT match(dict="allow", field=src_ip, column=ip, require=true)`:             "require=",
		`* | NOT match(dict="allow", field=src_ip, column=ip, strict=true)`:              "strict=",
		`* | match(dict="allow", field=src_ip, column=ip, include=[ip]) OR user="admin"`: "include=",
	} {
		if got := matchErr(t, q, matchConditionOpts()); !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want it to name %s", q, got, want)
		}
	}
}

// A lookup that cannot be resolved reports the same errors as the step form.
func TestNotMatchUnresolvedLookup(t *testing.T) {
	opts := matchConditionOpts()
	if got := matchErr(t, `* | NOT match(dict="nope", field=src_ip, column=ip)`, opts); !strings.Contains(got, "not found in this fractal or prism") {
		t.Fatalf("got %q", got)
	}
	opts.Dictionaries = nil
	if got := matchErr(t, `* | NOT match(dict="allow", field=src_ip, column=ip)`, opts); !strings.Contains(got, "no dictionaries") {
		t.Fatalf("got %q", got)
	}
}

// A screened pattern lookup is a hit only when the screen and the lookup both
// pass, so NOT wraps the pair: a row the screen rejects is a miss and is kept.
func TestNotMatchPatternLookupNegatesTheScreenedHit(t *testing.T) {
	opts := matchConditionOpts()
	opts.Dictionaries["tools"] = map[string]string{"pattern": "dict_tools"}
	opts.PatternDicts = map[string]bool{"dict_tools": true}
	opts.PatternPrefilters = map[string]string{"dict_tools": "(SELECT pats)"}
	pipeline, err := ParseQuery(`* | NOT match(dict="tools", field=image, column=pattern)`)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := TranslateToSQL(pipeline, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "NOT ((multiMatchAny(") || !strings.Contains(sql, "(SELECT pats)) AND dictGetOrDefault('logs.dict_tools', '_match'") {
		t.Fatalf("NOT does not wrap the screened hit:\n%s", sql)
	}
}
