package parser_test

import (
	"cmp"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	{`* | outlier(bytes) | sort(_modified_z, desc) | head(2)`, []string{"_mz_val", "_modified_z"},
		[]string{"100\t65.4265", "4\t0.6745"}},
	{`* | outlier(bytes) | head(2)`, []string{"_mz_val", "_modified_z"},
		[]string{"1\t-1.349", "2\t-0.6745"}},
	{`* | outlier(bytes) | tail(1)`, []string{"_mz_val", "_modified_z"},
		[]string{"100\t65.4265"}},
	{`* | outlier(bytes) | limit(2)`, []string{"_mz_val", "_modified_z"},
		[]string{"100\t65.4265", "4\t0.6745"}},
	{`* | outlier(bytes) | head(4) | tail(1)`, []string{"_mz_val", "_modified_z"},
		[]string{"4\t0.6745"}},
	{`* | outlier(bytes) | _modified_z > 0 | head(1)`, []string{"_mz_val", "_modified_z"},
		[]string{"4\t0.6745"}},
	{`* | outlier(bytes) | head(2) | _modified_z > -1`, []string{"_mz_val", "_modified_z"},
		[]string{"2\t-0.6745"}},
	{`* | outlier(bytes) | head(3) | user=bob`, []string{"_mz_val", "_modified_z"},
		[]string{"3\t0"}},
	{`* | outlier(bytes) | head(2) | sort(_modified_z, desc)`, []string{"_mz_val", "_modified_z"},
		[]string{"2\t-0.6745", "1\t-1.349"}},
	{`* | outlier(bytes) | sort(_modified_z, desc) | head(4) | tail(1)`, []string{"_mz_val", "_modified_z"},
		[]string{"2\t-0.6745"}},
	{`* | outlier(bytes) | head(2) | histogram(bytes, buckets=1)`, []string{"_bin_count"},
		[]string{"2"}},
	{`* | outlier(bytes) | sort(_modified_z, desc) | head(2) | histogram(bytes, buckets=1)`, []string{"_bin_count"},
		[]string{"2"}},
	{`* | outlier(bytes) | head(5) | x := 2 * 1`, []string{"x"},
		[]string{"2", "2", "2", "2", "2"}},
	{`* | groupby(user, function=sum(bytes)) | outlier(_sum) | sort(user) | sort(_sum) | head(5) | sort(user)`, []string{"user"},
		[]string{"alice", "bob", "carol"}},
	{`* | groupby(user) | outlier(_count) | sort(user) | head(2) | tail(1)`, []string{"user"},
		[]string{"bob"}},
	{`* | groupby(user, function=sum(bytes)) | outlier(_sum) | sort(_sum, desc) | head(2) | _modified_z > -1`, []string{"user", "_modified_z"},
		[]string{"carol\t15.6821", "bob\t0"}},
	{`* | join(user) { * | groupby(user) } | outlier(bytes) | _join__count = 2 | head(5)`, []string{"_mz_val", "_modified_z"},
		[]string{"1\t-1.349", "2\t-0.6745", "3\t0"}},
	// A cap selects from the rows the query without it scores: here the newest 3.
	{`* | outlier(bytes) | head(1)`, []string{"_mz_val", "_modified_z"},
		[]string{"3\t-0.6745"}},
	{`* | groupby(user, function=sum(bytes)) | outlier(_sum) | sort(_modified_z, desc) | head(1)`, []string{"user", "_modified_z"},
		[]string{"carol\t15.6821"}},
	{`* | groupby(user, function=count()) | outlier(_count) | z := _modified_z * 2`, []string{"user", "z"},
		[]string{"alice\t0", "bob\t0", "carol\t0"}},
	// An assignment that does not read the score is computed on the log rows, so
	// each keeps its identity and the newest rows are the ones scored.
	{`* | outlier(bytes) | x := 2 * 1`, []string{"log_id", "timestamp", "x"},
		[]string{"r1\t2026-03-04 10:00:00.000\t2", "r2\t2026-03-04 10:01:00.000\t2", "r3\t2026-03-04 10:02:00.000\t2",
			"r4\t2026-03-04 10:03:00.000\t2", "r5\t2026-03-04 10:04:00.000\t2"}},
	{`* | outlier(bytes) | x := len(user)`, []string{"log_id", "_modified_z", "x"},
		[]string{"r3\t-0.6745\t3", "r4\t0\t3", "r5\t64.752\t5"}},
	{`* | outlier(bytes) | x := len(user) | x > 3`, []string{"log_id", "_modified_z"},
		[]string{"r1\t-1.349", "r2\t-0.6745", "r5\t65.4265"}},
	{`* | outlier(bytes) | x := len(user) | x := x + 1`, []string{"log_id", "x"},
		[]string{"r1\t6", "r2\t6", "r3\t4", "r4\t4", "r5\t6"}},
	{`* | outlier(bytes) | x := len(user) | table(x, log_id, _modified_z)`, []string{"log_id", "x", "_modified_z"},
		[]string{"r1\t5\t-1.349", "r2\t5\t-0.6745", "r3\t3\t0", "r4\t3\t0.6745", "r5\t5\t65.4265"}},
	{`* | join(user) { * | groupby(user) } | outlier(bytes) | x := _join__count * 2`, []string{"log_id", "x"},
		[]string{"r1\t4", "r2\t4", "r3\t4", "r4\t4", "r5\t2"}},
}

// windowScoreMaxRows overrides MaxRows (100) for a case.
var windowScoreMaxRows = map[string]int{
	"* | outlier(bytes) | head(1)":        3,
	"* | outlier(bytes) | x := len(user)": 3,
	"* | join(user) { * | groupby(user) } | outlier(bytes) | _join__count = 2 | head(5)": 3,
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
	for i, c := range windowScoreCases {
		opts := parser.QueryOptions{StartTime: start, EndTime: start.Add(30 * 24 * time.Hour), MaxRows: cmp.Or(windowScoreMaxRows[c.query], 100), FractalID: "f1"}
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
		// A sorted or capped query is checked in its order.
		if !regexp.MustCompile(`\b(sort|head|tail|limit)\(`).MatchString(c.query) {
			rows, want = slices.Sorted(slices.Values(rows)), slices.Sorted(slices.Values(want))
		}
		if !slices.Equal(rows, want) {
			t.Errorf("%s\n  got  %q\n  want %q", c.query, rows, want)
		}
	}
}
