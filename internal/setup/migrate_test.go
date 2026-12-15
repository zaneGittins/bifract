package setup

import (
	"fmt"
	"io/fs"
	"path"
	"strings"
	"testing"
	"testing/fstest"

	dbpkg "bifract/db"
)

func TestParseMaxNumber(t *testing.T) {
	tests := []struct {
		name string
		out  string
		want int
	}{
		{"clickhouse-client bare value", "17\n", 17},
		{"psql table output", " coalesce \n----------\n       84\n(1 row)\n\n", 84},
		{"psql max header", " max \n-----\n   3\n(1 row)\n", 3},
		{"empty ledger", "0\n", 0},
		{"no output", "", 0},
		{"error text only", "Code: 60. DB::Exception: Table logs._bifract_migrations does not exist.", 0},
		{"notice before the value", "NOTICE:  relation exists, skipping\n12\n", 12},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseMaxNumber(tt.out); got != tt.want {
				t.Errorf("parseMaxNumber(%q) = %d, want %d", tt.out, got, tt.want)
			}
		})
	}
}

func TestLoadMigrationsOrderAndNaming(t *testing.T) {
	fsys := fstest.MapFS{
		"m/010_ten.sql":        {Data: []byte("SELECT 10")},
		"m/002_two.sql":        {Data: []byte("SELECT 2")},
		"m/1_one.sql":          {Data: []byte("SELECT 1")},
		"m/README.md":          {Data: []byte("not sql")},
		"m/notes.sql":          {Data: []byte("no number prefix")},
		"m/abc_letters.sql":    {Data: []byte("non-numeric prefix")},
		"m/sub/003_nested.sql": {Data: []byte("SELECT 3")},
	}
	got, err := LoadMigrations(fsys, "m")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, m := range got {
		names = append(names, fmt.Sprintf("%d:%s", m.Number, m.Name))
	}
	want := []string{"1:1_one", "2:002_two", "3:003_nested", "10:010_ten"}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Errorf("LoadMigrations = %v, want %v", names, want)
	}
	if got[0].SQL != "SELECT 1" {
		t.Errorf("SQL not loaded: %q", got[0].SQL)
	}

	if _, err := LoadMigrations(fsys, "missing"); err == nil {
		t.Error("a missing directory loaded without error")
	}
}

// Both schemas track progress as max(number) in _bifract_migrations, so two files
// sharing a number, or a file the loader cannot parse, are migrations that
// silently never run on some installs.
func TestShippedMigrationsAreUniquelyNumbered(t *testing.T) {
	sets := []struct {
		name string
		fsys fs.FS
		dir  string
	}{
		{"postgres", postgresMigrations, "migrations/postgres"},
		{"clickhouse", dbpkg.ClickHouseMigrations, dbpkg.ClickHouseMigrationsDir},
	}
	for _, set := range sets {
		t.Run(set.name, func(t *testing.T) {
			files, err := fs.Glob(set.fsys, path.Join(set.dir, "*.sql"))
			if err != nil {
				t.Fatal(err)
			}
			migrations, err := LoadMigrations(set.fsys, set.dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(migrations) != len(files) {
				t.Errorf("loaded %d of %d .sql files; a file not named NNN_name.sql is never applied", len(migrations), len(files))
			}
			seen := map[int]string{}
			for i, m := range migrations {
				if prev, ok := seen[m.Number]; ok {
					t.Errorf("%s and %s share number %d", prev, m.Name, m.Number)
				}
				seen[m.Number] = m.Name
				if i > 0 && m.Number < migrations[i-1].Number {
					t.Errorf("not sorted: %s after %s", m.Name, migrations[i-1].Name)
				}
				if strings.TrimSpace(m.SQL) == "" {
					t.Errorf("%s is empty", m.Name)
				}
			}
		})
	}
}

// The raw_log stamp boundary has to name a migration that exists, or the stamp
// would mark a level no file reaches.
func TestRawLogSplitMigrationExists(t *testing.T) {
	migrations, err := LoadMigrations(dbpkg.ClickHouseMigrations, dbpkg.ClickHouseMigrationsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations {
		if m.Number == dbpkg.RawLogSplitMigration {
			if !strings.Contains(m.SQL, "DROP COLUMN IF EXISTS raw_log") {
				t.Errorf("migration %s is the raw_log split marker but does not drop raw_log", m.Name)
			}
			return
		}
	}
	t.Fatalf("no ClickHouse migration numbered %d", dbpkg.RawLogSplitMigration)
}
