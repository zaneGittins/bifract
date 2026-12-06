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

// windowScoreRows have bytes 1, 2, 3, 4 and 100: the median is 3 and the MAD 1,
// so each row's modified z-score is 0.6745 * (bytes - 3).
var windowScoreRows = [][3]string{
	{"2026-03-04 10:00:00.000", "r1", `{"user":"alice","bytes":"1"}`},
	{"2026-03-04 10:01:00.000", "r2", `{"user":"alice","bytes":"2"}`},
	{"2026-03-04 10:02:00.000", "r3", `{"user":"bob","bytes":"3"}`},
	{"2026-03-04 10:03:00.000", "r4", `{"user":"bob","bytes":"4"}`},
	{"2026-03-04 10:04:00.000", "r5", `{"user":"carol","bytes":"100"}`},
}

// windowScoreCases compute from a window score after it. The score exists only
// above the window layers, so that is where the assignment must be computed.
var windowScoreCases = []struct {
	query string
	cols  []string
	want  []string
}{
	{`* | outlier(bytes) | z := _modified_z * 2`, []string{"_mz_val", "z"},
		[]string{"1\t-2.698", "2\t-1.349", "3\t0", "4\t1.349", "100\t130.853"}},
	{`* | modifiedzscore(bytes) | z := _modified_z * 2`, []string{"_mz_val", "z"},
		[]string{"1\t-2.698", "2\t-1.349", "3\t0", "4\t1.349", "100\t130.853"}},
	{`* | outlier(bytes) | z := _modified_z * 2 | z > 3`, []string{"_mz_val", "z"},
		[]string{"100\t130.853"}},
	{`* | outlier(bytes) | z := _modified_z * 2 | y := z + 1 | y > 0`, []string{"_mz_val", "y"},
		[]string{"3\t1", "4\t2.349", "100\t131.853"}},
	{`* | outlier(bytes) | z := _modified_z * 2 | user=carol`, []string{"_mz_val", "z"},
		[]string{"100\t130.853"}},
	{`* | outlier(bytes) | z := _modified_z * 2 | z := z + 1 | z > 0`, []string{"_mz_val", "z"},
		[]string{"3\t1", "4\t2.349", "100\t131.853"}},
	{`* | outlier(bytes) | _modified_z := _modified_z * 2 | _modified_z > 3`, []string{"_mz_val", "_modified_z"},
		[]string{"100\t130.853"}},
	{`* | outlier(bytes) | flag := _is_outlier | flag = "1"`, []string{"_mz_val", "flag"},
		[]string{"100\t1"}},
	{`* | outlier(bytes) | z := _modified_z * 2 | sort(z, desc)`, []string{"_mz_val", "z"},
		[]string{"100\t130.853", "4\t1.349", "3\t0", "2\t-1.349", "1\t-2.698"}},
	{`* | groupby(user, function=count()) | outlier(_count) | z := _modified_z * 2`, []string{"user", "z"},
		[]string{"alice\t0", "bob\t0", "carol\t0"}},
}

// TestAssignmentsAfterWindowScoreExecute runs assignments that read a window
// score in ClickHouse and checks the values they compute.
func TestAssignmentsAfterWindowScoreExecute(t *testing.T) {
	bin := clickhouseBin(t)
	dir := t.TempDir()
	var script strings.Builder
	script.WriteString(strings.TrimRight(strings.TrimSpace(db.ClickHouseSQL), ";") + ";\nUSE logs;\n")
	var rows []string
	for _, r := range windowScoreRows {
		rows = append(rows, fmt.Sprintf("('%s', '%s', '%s', 'f1')", r[0], r[1], r[2]))
	}
	script.WriteString("INSERT INTO logs (timestamp, log_id, fields, fractal_id) VALUES " + strings.Join(rows, ", ") + ";\n")
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	opts := parser.QueryOptions{StartTime: start, EndTime: start.Add(30 * 24 * time.Hour), MaxRows: 100, FractalID: "f1"}
	for i, c := range windowScoreCases {
		pl, err := parser.ParseQuery(c.query)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		r, err := parser.TranslateToSQLWithOrder(pl, opts)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		for _, col := range c.cols {
			if !slices.Contains(r.FieldOrder, col) {
				t.Errorf("%s: %s is not displayed: %v", c.query, col, r.FieldOrder)
			}
		}
		fmt.Fprintf(&script, "SELECT 'CASE %d' FORMAT TSV;\nSELECT %s FROM (%s) FORMAT TSV;\n",
			i, strings.Join(c.cols, ", "), strings.TrimRight(r.SQL, "; \n"))
	}
	path := filepath.Join(dir, "windowscore.sql")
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
	for i, c := range windowScoreCases {
		rows, want := got[i], c.want
		// A sorted query is checked in its order.
		if !strings.Contains(c.query, "sort(") {
			rows, want = slices.Sorted(slices.Values(rows)), slices.Sorted(slices.Values(want))
		}
		if !slices.Equal(rows, want) {
			t.Errorf("%s\n  got  %q\n  want %q", c.query, rows, want)
		}
	}
}
