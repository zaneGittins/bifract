package parser

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Every caller reads stored text, so a saved rule's comments must never reach the lexer.
func TestParseQueryIgnoresCommentLines(t *testing.T) {
	plain, err := ParseQuery("status=500 | head(5)")
	if err != nil {
		t.Fatal(err)
	}
	commented, err := ParseQuery("// why\nstatus=500\n  // noisy\n| head(5)\n// end")
	if err != nil {
		t.Fatalf("a comment line should parse: %v", err)
	}
	if !reflect.DeepEqual(commandNames(commented), commandNames(plain)) ||
		!reflect.DeepEqual(commented.Filters(), plain.Filters()) {
		t.Fatalf("comments changed the pipeline: %+v, want %+v", commented, plain)
	}
}

func commandNames(p *PipelineNode) []string {
	names := make([]string, 0, len(p.Commands()))
	for _, c := range p.Commands() {
		names = append(names, c.Name)
	}
	return names
}

// An empty pipeline scans everything, so a rule commented out must not become one.
func TestParseQueryRefusesOnlyComments(t *testing.T) {
	for _, q := range []string{"// off", "// off\n\n  // still off\n"} {
		if _, err := ParseQuery(q); err == nil || !strings.Contains(err.Error(), "only comments") {
			t.Fatalf("ParseQuery(%q) error = %v", q, err)
		}
	}
}

// A literal is the query's data, so a line in one that starts with // is not a comment.
func TestCommentsLeaveLiteralsAlone(t *testing.T) {
	for _, q := range []string{
		"msg=\"a\n// b\"",
		"msg='a\n// b'",
		"msg=/foo\n//bar/",
	} {
		if got, blanked := StripComments(q); got != q || blanked != 0 {
			t.Fatalf("StripComments(%q) = %q, %d", q, got, blanked)
		}
	}

	got, blanked := StripComments("// why\nmsg=\"a\n// b\"\n// end")
	if want := "      \nmsg=\"a\n// b\"\n      "; got != want || blanked != 12 {
		t.Fatalf("got %q, %d; want %q, 12", got, blanked, want)
	}
}

// Sub-lexers read fragments such as argument text, where a leading // is not a comment.
func TestOnlyStripCommentsScansForComments(t *testing.T) {
	if _, err := NewLexer("// not skipped").Tokenize(); err == nil {
		t.Fatal("a plain lexer must keep refusing //")
	}
}

// A // after whitespace ends the line as a comment; touching text, it is the text's.
// The editor reads the same cases (test/e2e/bql-comments-unit.spec.js), so the two
// sides cannot drift apart.
func TestTrailingComments(t *testing.T) {
	raw, err := os.ReadFile("testdata/comments.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct{ In, Want string }
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if got, _ := StripComments(c.In); got != c.Want {
			t.Errorf("StripComments(%q) = %q, want %q", c.In, got, c.Want)
		}
	}
}

// A trailing comment changes nothing about what runs.
func TestTrailingCommentsTranslateLikeTheBareQuery(t *testing.T) {
	opts := QueryOptions{
		StartTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		EndTime:   time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		MaxRows:   1000,
	}
	cases := []struct{ commented, plain string }{
		{"image = blah //like this", "image = blah"},
		{`image="a // b" // why`, `image="a // b"`},
		{"image=/x/i //case-insensitive", "image=/x/i"},
		{"* | head(5) // note", "* | head(5)"},
		{"status=500 // server errors\n| groupby(host) // per host", "status=500\n| groupby(host)"},
		{"status=500 | // note\ngroupby(host)", "status=500 | groupby(host)"},
		{"* | groupby(host, // which machine\n  user)", "* | groupby(host, user)"},
		{"* | x := bytes / 1e6 // MB\n| x > 1", "* | x := bytes / 1e6\n| x > 1"},
		{"let &n := 500; // threshold\nlen(commandline) > &n", "let &n := 500;\nlen(commandline) > &n"},
		{"chain(user, within=1h) {\n  event_id=1; // first\n  event_id=2 // then\n}", "chain(user, within=1h) {\n  event_id=1;\n  event_id=2\n}"},
		{"image = blah\t//tab", "image = blah"},
		{"image = blah //crlf\r\n| head(5)", "image = blah\r\n| head(5)"},
	}
	for _, c := range cases {
		if got, want := mustTranslate(t, c.commented, opts), mustTranslate(t, c.plain, opts); got != want {
			t.Errorf("%q translated differently from %q:\n%s\nvs\n%s", c.commented, c.plain, got, want)
		}
	}
	if _, err := ParseQuery("  // only a note"); err == nil || !strings.Contains(err.Error(), "only comments") {
		t.Fatalf("a query that is only a comment: %v", err)
	}
}

// Blanking a comment must not move what an error points at.
func TestTrailingCommentKeepsErrorOffsets(t *testing.T) {
	q := "a=b // ünïcödé\n| groupby(a b)"
	_, err := ParseQuery(q)
	start, end, ok := ErrorPosition(err)
	want := len([]rune("a=b // ünïcödé\n| groupby(a "))
	if !ok || start != want || end != want+1 {
		t.Fatalf("span = [%d,%d) ok=%v, want [%d,%d)", start, end, ok, want, want+1)
	}
}
