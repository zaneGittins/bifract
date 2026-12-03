package parser

import (
	"strings"
	"testing"
)

// groupby() over a subquery source groups by the source's columns by name: the
// source has no fields column to read a JSON path from.
func TestGroupByReadsSourceColumns(t *testing.T) {
	src := serverOpts()
	src.SourceSubquery = "SELECT 'a' AS ip, 'b' AS user, 3 AS hits"
	src.SourceColumns, src.SourceNumericColumns = []string{"ip", "user", "hits"}, []string{"hits"}
	for _, tc := range []struct{ query, want string }{
		{"groupby(ip)", "SELECT ip, COUNT(*) AS _count FROM"},
		{"groupby([ip, user])", "SELECT ip, user, COUNT(*) AS _count FROM"},
		{"groupby(hits)", "SELECT hits, COUNT(*) AS _count FROM"},
		{"groupby([ip, user], distinct=true)", "COUNT(DISTINCT user) AS _count"},
	} {
		sql, err := TranslateToSQL(mustParse(t, tc.query), src)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if strings.Contains(sql, "fields.") || !strings.Contains(sql, tc.want) {
			t.Errorf("%s: want %q and no fields. read in\n%s", tc.query, tc.want, sql)
		}
	}

	// A field the logs table stores in JSON still reads its path.
	sql, err := TranslateToSQL(mustParse(t, "groupby(ip)"), serverOpts())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "fields.`ip`::String AS ip") {
		t.Errorf("logs table groupby: want the JSON path in\n%s", sql)
	}
}
