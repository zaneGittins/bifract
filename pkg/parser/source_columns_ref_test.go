package parser

import (
	"strings"
	"testing"
)

// Commands that read a stored field read a subquery source's column by name: the
// source has no fields column to read a JSON path from.
func TestStoredReadsUseSourceColumns(t *testing.T) {
	src := func() QueryOptions {
		o := serverOpts()
		o.SourceSubquery = "SELECT now64(3) AS timestamp, 'a' AS user, 'b' AS host, 'T1A' AS sha, 3 AS hits, 'x' AS image"
		o.SourceColumns, o.SourceNumericColumns = []string{"timestamp", "user", "host", "sha", "hits", "image"}, []string{"hits"}
		return o
	}
	tlsh := src()
	tlsh.HasTLSHFilter, tlsh.TLSHMatches = true, []TLSHMatch{{Digest: "d", Distance: 1, Needle: "T1A"}}
	for _, tc := range []struct {
		query string
		opts  QueryOptions
		want  string
	}{
		{"chain(user, within=1h) { image=a; image=b; }", src(), "SELECT user, sequenceCount"},
		{"chain(hits, within=1h) { image=a; image=b; }", src(), "SELECT hits, sequenceCount"},
		{"chain([user, host], within=1h) { image=a; image=b; }", src(), "[user, host]"},
		{"chain([user, hits], within=1h) { image=a; image=b; }", src(), "[user, toString(hits)]"},
		{"tlsh(field=sha, hash=T1A)", tlsh, "sha IN ('d')"},
	} {
		sql, err := TranslateToSQL(mustParse(t, tc.query), tc.opts)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if strings.Contains(sql, "fields.") || !strings.Contains(sql, tc.want) {
			t.Errorf("%s: want %q and no fields. read in\n%s", tc.query, tc.want, sql)
		}
	}
}
