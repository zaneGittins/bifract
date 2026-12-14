package parser_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"bifract/db"
	"bifract/pkg/parser"
)

// matchConditionRows: 10.0.0.1 and 10.0.0.2 are in the lookup, 10.0.0.9 is not,
// and r4 has no src_ip at all.
var matchConditionRows = [][3]string{
	{"2026-03-04 10:00:00.000", "r1", `{"user":"alice","src_ip":"10.0.0.1"}`},
	{"2026-03-04 10:01:00.000", "r2", `{"user":"bob","src_ip":"10.0.0.2"}`},
	{"2026-03-04 10:02:00.000", "r3", `{"user":"carol","src_ip":"10.0.0.9"}`},
	{"2026-03-04 10:03:00.000", "r4", `{"user":"admin"}`},
	{"2026-03-04 10:04:00.000", "r5", `{"user":"admin","src_ip":"10.0.0.1"}`},
}

var matchConditionCases = []struct {
	query string
	cols  []string
	want  []string
}{
	{`* | NOT match(dict="allow", field=src_ip, column=ip)`, []string{"log_id"}, []string{"r3", "r4"}},
	{`* | match(dict="allow", field=src_ip, column=ip, include=[ip], require=true)`, []string{"log_id"}, []string{"r1", "r2", "r5"}},
	{`* | NOT match(dict="allow", field=src_ip, column=ip) OR user="admin"`, []string{"log_id"}, []string{"r3", "r4", "r5"}},
	{`user!="admin" | NOT match(dict="allow", field=src_ip, column=ip)`, []string{"log_id"}, []string{"r3"}},
	{`* | ip := concat(src_ip, "") | NOT match(dict="allow", field=ip, column=ip)`, []string{"log_id"}, []string{"r3", "r4"}},
	{`* | groupby(src_ip) | NOT match(dict="allow", field=src_ip, column=ip)`, []string{"src_ip", "_count"}, []string{"\t1", "10.0.0.9\t1"}},
	{`* | match(dict="allow", field=src_ip, column=ip)`, []string{"log_id"}, []string{"r1", "r2", "r5"}},
	{`match(dict="allow", field=src_ip, column=ip) | groupby(user)`, []string{"user", "_count"}, []string{"admin\t1", "alice\t1", "bob\t1"}},
}

// TestMatchConditionExecutes runs match() as a condition in ClickHouse against a
// real lookup and checks which rows it keeps.
func TestMatchConditionExecutes(t *testing.T) {
	bin := clickhouseBin(t)
	dir := t.TempDir()
	var script strings.Builder
	script.WriteString(strings.TrimRight(strings.TrimSpace(db.ClickHouseSQL), ";") + ";\nUSE logs;\n")
	var rows []string
	for _, r := range matchConditionRows {
		rows = append(rows, fmt.Sprintf("('%s', '%s', '%s', 'f1')", r[0], r[1], r[2]))
	}
	script.WriteString("INSERT INTO logs (timestamp, log_id, fields, fractal_id) VALUES " + strings.Join(rows, ", ") + ";\n")
	script.WriteString("CREATE TABLE allow_src (key String) ENGINE = Memory;\n")
	script.WriteString("INSERT INTO allow_src VALUES ('10.0.0.1'), ('10.0.0.2');\n")
	script.WriteString("CREATE DICTIONARY lookup_allow (key String) PRIMARY KEY key SOURCE(CLICKHOUSE(DB 'logs' TABLE 'allow_src')) LAYOUT(HASHED()) LIFETIME(0);\n")

	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for i, c := range matchConditionCases {
		opts := parser.QueryOptions{StartTime: start, EndTime: start.Add(30 * 24 * time.Hour), MaxRows: 100, FractalID: "f1",
			DictionaryDatabase: "logs", Dictionaries: map[string]map[string]string{"allow": {"ip": "lookup_allow"}}}
		pl, err := parser.ParseQuery(c.query)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		r, err := parser.TranslateToSQLWithOrder(pl, opts)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		fmt.Fprintf(&script, "SELECT 'CASE %d' FORMAT TSV;\nSELECT %s FROM (%s) FORMAT TSV;\n",
			i, strings.Join(c.cols, ", "), strings.TrimRight(r.SQL, "; \n"))
	}
	path := filepath.Join(dir, "matchcondition.sql")
	if err := os.WriteFile(path, []byte(script.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(bin, "local", "--path", filepath.Join(dir, "data"), "--multiquery", "--queries-file", path).CombinedOutput()
	if err != nil {
		t.Fatalf("clickhouse local: %v\n%s", err, out)
	}
	got := map[int][]string{}
	current := -1
	for _, line := range strings.Split(strings.TrimRight(string(out), "\n"), "\n") {
		if n, ok := strings.CutPrefix(line, "CASE "); ok {
			fmt.Sscan(n, &current)
			continue
		}
		if current >= 0 {
			got[current] = append(got[current], line)
		}
	}
	for i, c := range matchConditionCases {
		rows, want := slices.Sorted(slices.Values(got[i])), slices.Sorted(slices.Values(c.want))
		if !slices.Equal(rows, want) {
			t.Errorf("%s\n  got  %q\n  want %q", c.query, rows, want)
		}
	}
}
