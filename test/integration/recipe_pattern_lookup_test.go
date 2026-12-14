//go:build integration

// A pattern list's lookups are screened with one Hyperscan pass over the whole
// list once ClickHouse has compiled it, and go to the dictionary alone when it
// cannot. The matches must be the same either way.
//
//	go test -tags integration ./test/integration/ -run TestPatternLookup -v

package integration

import (
	"bufio"
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPatternLookup(t *testing.T) {
	t.Parallel()
	c := New(t)

	fractalID, scoped := newFractal(t, c, "patterns")
	shipper := newShipper(t, scoped, fractalID)

	end := time.Now().UTC().Truncate(time.Millisecond)
	body := func(q string) map[string]any {
		return map[string]any{
			"query": q, "fractal_id": fractalID,
			"start": end.Add(-24 * time.Hour).Format(time.RFC3339Nano), "end": end.Format(time.RFC3339Nano),
		}
	}
	logs := []map[string]any{
		{"image": `C:\PROGRAM FILES\TeamViewer\tv_x64.exe`},
		{"image": `D:\tools\AnyDesk.EXE`},
		{"image": `C:\tools\notanydesk.exe`},
		{"image": `C:\Windows\System32\svchost.exe`},
	}
	// AnyDesk is old enough to land in a histogram chunk behind the newest.
	for i := range logs {
		logs[i]["timestamp"] = end.Add(-time.Duration(i+1) * time.Minute).Format(time.RFC3339Nano)
	}
	logs[1]["timestamp"] = end.Add(-20 * time.Hour).Format(time.RFC3339Nano)
	shipper.DoRaw(t, "POST", "/ingest", logs, nil)
	Eventually(t, "the ingested logs to become queryable", 120*time.Second, func() bool {
		var res struct {
			Results []struct {
				Count int `json:"_count"`
			} `json:"results"`
		}
		c.DoRaw(t, "POST", "/query", body("* | count()"), &res)
		return len(res.Results) == 1 && res.Results[0].Count == len(logs)
	})

	var dict struct {
		ID string `json:"id"`
	}
	scoped.Do(t, "POST", "/dictionaries", map[string]any{
		"name": "rmm", "kind": "pattern", "key_column": "path",
		"columns": []map[string]any{{"name": "path"}, {"name": "tool"}},
	}, &dict)
	// Deleting the fractal leaves a dictionary's ClickHouse objects behind.
	t.Cleanup(func() {
		if code := scoped.Status(t, "DELETE", "/dictionaries/"+dict.ID, nil); code >= 300 {
			t.Logf("could not clean up dictionary %s: %d", dict.ID, code)
		}
	})
	upsert := func(path, tool string) {
		scoped.Do(t, "POST", "/dictionaries/"+dict.ID+"/data", map[string]any{
			"rows": []map[string]any{{"fields": map[string]string{"path": path, "tool": tool}}},
		}, nil)
	}
	upsert(`(?i)^C:\\Program Files\\TeamViewer\\.*$`, "TeamViewer")
	upsert(`(?i)(?:^|[\\/])anydesk\.exe$`, "AnyDesk")

	const q = `* | match(dict="rmm", field=image, column=path, include=[tool, path], require=true) | table(image, tool)`
	want := map[string]string{
		`C:\PROGRAM FILES\TeamViewer\tv_x64.exe`: "TeamViewer",
		`D:\tools\AnyDesk.EXE`:                   "AnyDesk",
	}
	run := func() (map[string]string, string) {
		t.Helper()
		var res struct {
			Success bool                `json:"success"`
			Error   string              `json:"error"`
			SQL     string              `json:"sql"`
			Results []map[string]string `json:"results"`
		}
		c.DoRaw(t, "POST", "/query", body(q), &res)
		if !res.Success {
			t.Fatalf("query failed: %s", res.Error)
		}
		got := map[string]string{}
		for _, r := range res.Results {
			got[r["image"]] = r["tool"]
		}
		return got, res.SQL
	}

	// The list is compiled in the background after the edit returns.
	var got map[string]string
	Eventually(t, "the list to be screened", 60*time.Second, func() bool {
		var sql string
		got, sql = run()
		return strings.Contains(sql, "multiMatchAny(")
	})
	if !reflect.DeepEqual(got, want) {
		t.Errorf("screened lookup matched %v, want %v", got, want)
	}

	// The streamed timeline covers the whole range: every match is counted.
	raw, _ := json.Marshal(body(q))
	var counted int
	sc := bufio.NewScanner(bytes.NewReader(c.Raw(t, "POST", "/query/stream", "application/json", raw)))
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var f struct {
			Type    string `json:"type"`
			Buckets []int  `json:"buckets"`
		}
		if err := json.Unmarshal(sc.Bytes(), &f); err != nil {
			t.Fatalf("frame %q: %v", sc.Text(), err)
		}
		switch f.Type {
		case "histogram":
			counted = 0
			for _, n := range f.Buckets {
				counted += n
			}
		case "error", "histogram_end":
			t.Fatalf("stream frame %s: %s", f.Type, sc.Text())
		}
	}
	if counted != len(want) {
		t.Errorf("the timeline counted %d matches, want %d", counted, len(want))
	}

	// Hyperscan refuses (?U), which RE2 accepts. The list loses its screen, and
	// the query must neither fail nor change its answer.
	upsert(`(?U)^Z:\\never\\.+$`, "Never")
	got, sql := run()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("unscreened lookup matched %v, want %v", got, want)
	}
	if strings.Contains(sql, "multiMatchAny(") {
		t.Errorf("a list Hyperscan refuses must not be screened:\n%s", sql)
	}
}

// Any column of a pattern list can become a regex key after the fact, matched
// like the list's own key through its own REGEXP_TREE, while the list's own key
// keeps working. A column holding an invalid expression cannot switch, and no
// write may add one once it has.
//
//	go test -tags integration ./test/integration/ -run TestPatternLookupRegexKey -v
func TestPatternLookupRegexKey(t *testing.T) {
	t.Parallel()
	c := New(t)

	fractalID, scoped := newFractal(t, c, "patternregexkey")
	shipper := newShipper(t, scoped, fractalID)

	end := time.Now().UTC().Truncate(time.Millisecond)
	body := func(q string) map[string]any {
		return map[string]any{
			"query": q, "fractal_id": fractalID,
			"start": end.Add(-time.Hour).Format(time.RFC3339Nano), "end": end.Format(time.RFC3339Nano),
		}
	}
	logs := []map[string]any{
		{"image": `C:\tools\AnyDesk.exe`, "commandline": `AnyDesk.exe --silent --install`},
		{"image": `C:\Windows\powershell.exe`, "commandline": `powershell -nop -enc ZQBjAGgAbwA=`},
		{"image": `C:\Windows\cmd.exe`, "commandline": `cmd /c whoami`},
	}
	for i := range logs {
		logs[i]["timestamp"] = end.Add(-time.Duration(i+1) * time.Minute).Format(time.RFC3339Nano)
	}
	shipper.DoRaw(t, "POST", "/ingest", logs, nil)
	Eventually(t, "the ingested logs to become queryable", 120*time.Second, func() bool {
		var res struct {
			Results []struct {
				Count int `json:"_count"`
			} `json:"results"`
		}
		c.DoRaw(t, "POST", "/query", body("* | count()"), &res)
		return len(res.Results) == 1 && res.Results[0].Count == len(logs)
	})

	var dict struct {
		ID      string `json:"id"`
		Columns []struct {
			Name     string `json:"name"`
			IsKey    bool   `json:"is_key"`
			KeyMatch string `json:"key_match"`
		} `json:"columns"`
	}
	scoped.Do(t, "POST", "/dictionaries", map[string]any{
		"name": "rmm_cmd", "kind": "pattern", "key_column": "path",
		"columns": []map[string]any{{"name": "path"}, {"name": "tool"}},
	}, &dict)
	t.Cleanup(func() {
		if code := scoped.Status(t, "DELETE", "/dictionaries/"+dict.ID, nil); code >= 300 {
			t.Logf("could not clean up dictionary %s: %d", dict.ID, code)
		}
	})
	scoped.Do(t, "POST", "/dictionaries/"+dict.ID+"/columns", map[string]any{"name": "cmd"}, nil)
	rows := func(rs ...map[string]string) int {
		var wire []map[string]any
		for _, r := range rs {
			wire = append(wire, map[string]any{"fields": r})
		}
		return scoped.Status(t, "POST", "/dictionaries/"+dict.ID+"/data", map[string]any{"rows": wire})
	}
	if code := rows(
		map[string]string{"path": `(?i)\\anydesk\.exe$`, "tool": "AnyDesk", "cmd": `(?i)\s--silent\b`},
		map[string]string{"path": `(?i)\\powershell\.exe$`, "tool": "PowerShell", "cmd": `(?i)^powershell\b.*\s-enc\s`},
		map[string]string{"path": `(?i)\\never\.exe$`, "tool": "Never"},
		map[string]string{"path": "badrow", "tool": "Bad", "cmd": "(unclosed"},
	); code != 200 {
		t.Fatalf("seeding rows: %d", code)
	}

	keyPath := "/dictionaries/" + dict.ID + "/columns/cmd/key"
	status, raw := scoped.call(t, "POST", keyPath, map[string]any{"match": "regex"})
	if status != 400 || !strings.Contains(string(raw), "(unclosed") {
		t.Fatalf("switching a column holding an invalid expression: %d %s", status, raw)
	}
	scoped.Do(t, "DELETE", "/dictionaries/"+dict.ID+"/data/badrow", nil, nil)
	scoped.Do(t, "POST", keyPath, map[string]any{"match": "regex"}, &dict)
	for _, col := range dict.Columns {
		if col.Name == "cmd" && (!col.IsKey || col.KeyMatch != "regex") {
			t.Fatalf("cmd after the switch: %+v", col)
		}
	}
	if code := rows(map[string]string{"path": "late", "cmd": "[z-a]"}); code != 400 {
		t.Errorf("writing an invalid expression to a regex key: %d", code)
	}

	run := func(q string) (map[string]string, string) {
		t.Helper()
		var res struct {
			Success bool                `json:"success"`
			Error   string              `json:"error"`
			SQL     string              `json:"sql"`
			Results []map[string]string `json:"results"`
		}
		c.DoRaw(t, "POST", "/query", body(q), &res)
		if !res.Success {
			t.Fatalf("%s: %s", q, res.Error)
		}
		got := map[string]string{}
		for _, r := range res.Results {
			got[r["image"]] = r["tool"]
		}
		return got, res.SQL
	}

	byCmd := `* | match(dict="rmm_cmd", field=commandline, column=cmd, include=[tool, path], require=true) | table(image, tool, path)`
	want := map[string]string{`C:\tools\AnyDesk.exe`: "AnyDesk", `C:\Windows\powershell.exe`: "PowerShell"}
	var got map[string]string
	Eventually(t, "the regex key to be screened", 60*time.Second, func() bool {
		var sql string
		got, sql = run(byCmd)
		return strings.Contains(sql, "groupArray(`cmd`)")
	})
	if !reflect.DeepEqual(got, want) {
		t.Errorf("regex key matched %v, want %v", got, want)
	}
	if got, _ := run(`* | NOT match(dict="rmm_cmd", field=commandline, column=cmd) | table(image)`); len(got) != 1 {
		t.Errorf("rows the regex key does not hold: %v", got)
	}
	held := map[string]string{}
	for image := range want {
		held[image] = ""
	}
	if got, _ := run(`match(dict="rmm_cmd", field=commandline, column=cmd) | table(image)`); !reflect.DeepEqual(got, held) {
		t.Errorf("rows the regex key holds, without include=: %v, want %v", got, held)
	}
	if got, _ := run(`* | match(dict="rmm_cmd", field=image, column=path, include=[tool], require=true) | table(image, tool)`); !reflect.DeepEqual(got, want) {
		t.Errorf("the list's own key matched %v, want %v", got, want)
	}

	// Back to exact: the stored expressions are compared byte for byte.
	scoped.Do(t, "POST", keyPath, map[string]any{"match": "exact"}, nil)
	if got, _ := run(byCmd); len(got) != 0 {
		t.Errorf("an exact key matched expressions: %v", got)
	}
}
