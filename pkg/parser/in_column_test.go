package parser

import (
	"strings"
	"testing"
)

// in() reads a field from the same place an equality filter does: a subquery
// source's column or a logs table column by name, any other field from its JSON path.
func TestInReadsFieldLikeEquality(t *testing.T) {
	src := serverOpts()
	src.SourceSubquery, src.SourceColumns = "SELECT 'a' AS user", []string{"user"}
	for _, tc := range []struct {
		field, want string
		opts        QueryOptions
	}{
		{"user", "user IN ('a')", src},
		{"user", "fields.`user`::String IN ('a')", serverOpts()},
		{"fractal_id", "fractal_id IN ('a')", serverOpts()},
		{"ingest_timestamp", "ingest_timestamp IN ('a')", serverOpts()},
		{"normalizer", "normalizer IN ('a')", serverOpts()},
		{"_normalizer", "normalizer IN ('a')", serverOpts()},
	} {
		for _, q := range []string{`in(` + tc.field + `, values=["a"])`, `NOT in(` + tc.field + `, values=["a"])`} {
			want := tc.want
			if strings.HasPrefix(q, "NOT") {
				want = strings.Replace(want, " IN ", " NOT IN ", 1)
			}
			sql, err := TranslateToSQL(mustParse(t, q), tc.opts)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if !strings.Contains(sql, want) {
				t.Errorf("%s (source %t): want %q in\n%s", q, tc.opts.SourceSubquery != "", want, sql)
			}
		}
	}
}
