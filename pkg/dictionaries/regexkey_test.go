package dictionaries

import (
	"net/http"
	"strings"
	"testing"
)

func patternList(t *testing.T, w *world) *Dictionary {
	t.Helper()
	d := mustCreate(t, w, CreateOptions{Name: "rmm", Kind: KindPattern, Columns: cols("re", "tool", "family")})
	if err := w.m.UpsertRows(ctx, d.ID, []DictionaryRow{
		{Fields: fields("re", `(?i)anydesk\.exe$`, "tool", `(?i)^any`, "family", "(unclosed")},
		{Fields: fields("re", `teamviewer`, "tool", "", "family", "remote")},
	}); err != nil {
		t.Fatal(err)
	}
	return d
}

func colOf(cs []DictionaryColumn, name string) DictionaryColumn {
	for _, c := range cs {
		if c.Name == name {
			return c
		}
	}
	return DictionaryColumn{}
}

// A regex key gets its own REGEXP_TREE, read in row order and skipping rows
// that leave the column empty, and carrying the marker and every other column,
// the list's own key included, as attributes.
func TestRegexKeyBuildsARegexpTree(t *testing.T) {
	w := newClusterWorld(t)
	d := patternList(t, w)
	primary := w.dictDDL(d.CHDictName)

	d, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex)
	if err != nil {
		t.Fatal(err)
	}
	if c := colOf(w.columnsOf(d.ID), "tool"); !c.IsKey || c.KeyMatch != KeyMatchRegex {
		t.Errorf("mode not stored: %+v", c)
	}
	ddl := w.dictDDL(chColDictName(d.ID, "tool"))
	for _, want := range []string{"LAYOUT(REGEXP_TREE)", "PRIMARY KEY `tool`", "`_match` String", "`re` String", "`family` String"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("regex key DDL missing %s:\n%s", want, ddl)
		}
	}
	if got := strings.Join(declaredAttrs(ddl), ","); got != PatternMatchAttr+",re,family" {
		t.Errorf("declared %s", got)
	}
	src := w.m.patternSourceQuery(d, "tool", d.Columns)
	for _, want := range []string{
		"`_bf_seq` AS id", "`tool` AS regexp", "['_match', 're', 'family'] AS keys", "['1', `re`, `family`] AS values",
		"FROM `logs`.`" + chDistTableName(d.ID) + "` FINAL WHERE notEmpty(`tool`)", "ORDER BY `_bf_seq`",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("source query missing %s: %s", want, src)
		}
	}
	if w.dictDDL(d.CHDictName) != primary {
		t.Error("the list's own dictionary changed")
	}
}

// An exact key on a pattern list stays an ordinary HASHED dictionary, and the
// default mode is exact.
func TestExactKeyOnAPatternListIsUnchanged(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	if _, err := w.m.SetColumnKey(ctx, d.ID, "family", ""); err != nil {
		t.Fatal(err)
	}
	if c := colOf(w.columnsOf(d.ID), "family"); !c.IsKey || c.KeyMatch != "" {
		t.Errorf("default mode %+v", c)
	}
	if ddl := w.dictDDL(chColDictName(d.ID, "family")); !strings.Contains(ddl, "LAYOUT(HASHED())") || strings.Contains(ddl, PatternMatchAttr) {
		t.Errorf("exact key DDL:\n%s", ddl)
	}
}

// One bad expression keeps a REGEXP_TREE from loading, so a column holding one
// is refused, naming what to fix, and left as it was.
func TestRegexKeyRefusesInvalidValues(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	before := len(w.ch.Executed())
	_, err := w.m.SetColumnKey(ctx, d.ID, "family", KeyMatchRegex)
	if !IsInvalidInput(err) || !strings.Contains(err.Error(), "(unclosed") || strings.Contains(err.Error(), "remote") {
		t.Fatalf("want a refusal naming the bad value: %v", err)
	}
	if colOf(w.columnsOf(d.ID), "family").IsKey || w.hasDictObject(chColDictName(d.ID, "family")) {
		t.Error("a refused column became a key")
	}
	for _, s := range w.ch.Executed()[before:] {
		if !strings.HasPrefix(s, "SELECT") {
			t.Errorf("a refusal changed ClickHouse: %s", s)
		}
	}

	// An exact key keeps matching exact values when the switch is refused.
	if _, err := w.m.SetColumnKey(ctx, d.ID, "family", KeyMatchExact); err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "family", KeyMatchRegex); !IsInvalidInput(err) {
		t.Fatalf("switching a bad column: %v", err)
	}
	if c := colOf(w.columnsOf(d.ID), "family"); !c.IsKey || c.KeyMatch == KeyMatchRegex {
		t.Errorf("a refused switch changed the mode: %+v", c)
	}
	if !strings.Contains(w.dictDDL(chColDictName(d.ID, "family")), "LAYOUT(HASHED())") {
		t.Error("a refused switch changed the layout")
	}
}

func TestRegexKeyNeedsAPatternList(t *testing.T) {
	w := newWorld(t)
	v := mustCreate(t, w, CreateOptions{Name: "users", Columns: cols("email", "dept")})
	if _, err := w.m.SetColumnKey(ctx, v.ID, "dept", KeyMatchRegex); !IsInvalidInput(err) {
		t.Errorf("regex key on a value list: %v", err)
	}
	p := patternList(t, w)
	if _, err := w.m.SetColumnKey(ctx, p.ID, "tool", "glob"); !IsInvalidInput(err) {
		t.Errorf("unknown mode: %v", err)
	}
	// The list's own key is a regex key already.
	before := len(w.ch.Executed())
	if _, err := w.m.SetColumnKey(ctx, p.ID, "re", KeyMatchRegex); err != nil || len(w.ch.Executed()) != before {
		t.Errorf("the primary key: %v", err)
	}
}

// A key switches mode in place, rebuilding only its own object, and asking for
// the mode it already has does nothing. Demoting forgets the mode.
func TestSwitchKeyMode(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	byTool := chColDictName(d.ID, "tool")
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchExact); err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(w.dictDDL(byTool), "LAYOUT(REGEXP_TREE)") {
		t.Errorf("exact to regex:\n%s", w.dictDDL(byTool))
	}
	before := len(w.ch.Executed())
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil || len(w.ch.Executed()) != before {
		t.Errorf("same mode again: %v, %d statements", err, len(w.ch.Executed())-before)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchExact); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(w.dictDDL(byTool), "LAYOUT(HASHED())") || colOf(w.columnsOf(d.ID), "tool").KeyMatch != "" {
		t.Errorf("regex to exact:\n%s", w.dictDDL(byTool))
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.UnsetColumnKey(ctx, d.ID, "tool"); err != nil {
		t.Fatal(err)
	}
	if c := colOf(w.columnsOf(d.ID), "tool"); c.IsKey || c.KeyMatch != "" || w.hasDictObject(byTool) {
		t.Errorf("demotion kept %+v", c)
	}
}

// Every write meets the rule of every regex key, not only the list's own key.
// An empty value is allowed: the regex key skips the row.
func TestWritesValidateRegexKeyColumns(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}
	err := w.m.UpsertRows(ctx, d.ID, []DictionaryRow{{Fields: fields("re", "x", "tool", "[z-a]")}})
	if !IsInvalidInput(err) || !strings.Contains(err.Error(), "tool") {
		t.Errorf("bad regex in a regex key: %v", err)
	}
	if err := w.m.UpsertRows(ctx, d.ID, []DictionaryRow{{Fields: fields("re", "y", "tool", "")}}); err != nil {
		t.Errorf("empty regex key value: %v", err)
	}
	if err := w.m.UpsertRows(ctx, d.ID, []DictionaryRow{{Fields: fields("re", "z", "family", "(still bad")}}); err != nil {
		t.Errorf("a plain column takes any value: %v", err)
	}
	if _, err := w.m.ImportCSV(ctx, d.ID, strings.NewReader("re,tool\nq,(bad\n"), ImportOptions{}); !IsInvalidInput(err) {
		t.Errorf("CSV with a bad regex key value: %v", err)
	}
}

// Only a regex key's object is probed as a pattern; an exact key on the same
// list is a hashed lookup.
func TestScopeMarksRegexKeysAsPatterns(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "family", KeyMatchExact); err != nil {
		t.Fatal(err)
	}
	s, err := w.m.ListDictionaryMappings(ctx, fractalA, "")
	if err != nil {
		t.Fatal(err)
	}
	byTool, byFamily := chColDictName(d.ID, "tool"), chColDictName(d.ID, "family")
	if s.Mappings["rmm"]["tool"] != byTool || s.Mappings["rmm"]["family"] != byFamily {
		t.Errorf("mappings %v", s.Mappings["rmm"])
	}
	if !s.Pattern[d.CHDictName] || !s.Pattern[byTool] || s.Pattern[byFamily] {
		t.Errorf("pattern objects %v", s.Pattern)
	}
}

// Each regex key is screened over its own column, and loses only its own screen
// to an expression Hyperscan refuses.
func TestRegexKeyHasItsOwnPrefilter(t *testing.T) {
	w := newWorld(t)
	d := patternList(t, w)
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}
	byTool := chColDictName(d.ID, "tool")
	prefilters := func() map[string]string {
		s, err := w.m.ListDictionaryMappings(ctx, fractalA, "")
		if err != nil {
			t.Fatal(err)
		}
		return s.Prefilter
	}
	want := "(SELECT groupArray(`tool`) FROM `logs`.`" + chTableName(d.ID) + "` FINAL WHERE notEmpty(`tool`))"
	if got := prefilters()[byTool]; got != want {
		t.Errorf("regex key prefilter = %q, want %q", got, want)
	}
	if prefilters()[d.CHDictName] == "" {
		t.Error("the list's own prefilter went missing")
	}

	if err := w.m.UpsertRows(ctx, d.ID, []DictionaryRow{{Fields: fields("re", "plain", "tool", "(?U)a+b")}}); err != nil {
		t.Fatal(err)
	}
	if p := prefilters(); p[byTool] != "" || p[d.CHDictName] == "" {
		t.Errorf("after a refused tool expression: %v", p)
	}

	// Back to exact: no screen for a hashed object, even one probed before.
	if err := w.m.DeleteRow(ctx, d.ID, "plain"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchExact); err != nil {
		t.Fatal(err)
	}
	if p := prefilters(); p[byTool] != "" {
		t.Errorf("an exact key kept a prefilter: %v", p)
	}
}

// A list filled from a URL can take a regex key. A record whose value there is
// not an expression is skipped like a bad key, and the mode survives a change
// of the list's key.
func TestRegexKeyOnASourcedList(t *testing.T) {
	w := sourcedWorld(t, false)
	f := newFeed(t, "re,tool,alt\nanydesk,(?i)^any,a1\nteamviewer,,a2\n")
	d, err := w.m.CreateDictionary(ctx, CreateOptions{FractalID: fractalA, Name: "feed", Kind: KindPattern,
		Source: &Source{URL: f.url, KeyField: "re"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.m.SetColumnKey(ctx, d.ID, "tool", KeyMatchRegex); err != nil {
		t.Fatal(err)
	}

	f.set(http.StatusOK, "re,tool,alt\nanydesk,(?i)^any,a1\nbroken,(unclosed,a3\nvnc,,a4\n")
	w.age(d.ID)
	if d, err = w.m.SyncSource(ctx, d.ID); err != nil {
		t.Fatal(err)
	}
	if got := keysOf(w.liveRows(d.ID), "re"); strings.Join(got, ",") != "anydesk,vnc" {
		t.Errorf("rows %v", got)
	}
	if st := w.statusOf(d.ID); st.Skipped != 1 || !strings.Contains(st.SkipSample, "(unclosed") {
		t.Errorf("status %+v", st)
	}

	w.age(d.ID)
	if d, err = w.m.SetSource(ctx, d.ID, Source{URL: f.url, KeyField: "alt"}); err != nil {
		t.Fatal(err)
	}
	if d.KeyColumn != "alt" {
		t.Fatalf("key %q", d.KeyColumn)
	}
	if c := colOf(d.Columns, "tool"); !c.IsKey || c.KeyMatch != KeyMatchRegex ||
		!strings.Contains(w.dictDDL(chColDictName(d.ID, "tool")), "REGEXP_TREE") {
		t.Errorf("tool after a rebuild: %+v", c)
	}
}
