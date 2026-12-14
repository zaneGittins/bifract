package setup

import (
	"fmt"
	"strings"
	"testing"
)

func pgOut(n int) []byte {
	return []byte(fmt.Sprintf(" coalesce \n----------\n %8d\n(1 row)\n\n", n))
}

func TestRunPostgresMigrationsAppliesOnlyNewOnes(t *testing.T) {
	all, err := LoadMigrations(postgresMigrations, "migrations/postgres")
	if err != nil || len(all) < 3 {
		t.Fatalf("need at least three postgres migrations: %v", err)
	}
	pending := all[len(all)-2:]
	applied := all[len(all)-3].Number

	fake := newFakeExec(t, fakeRule{Match: []string{"SELECT COALESCE(MAX(number), 0)"}, Stdout: pgOut(applied)})
	n, err := RunPostgresMigrations(&DockerOps{Dir: t.TempDir()}, "bifract", "bifractdb")
	if err != nil {
		t.Fatalf("RunPostgresMigrations: %v", err)
	}
	if n != len(pending) {
		t.Errorf("applied %d, want %d", n, len(pending))
	}

	var want []string
	want = append(want, createMigrationsTablePG, "SELECT COALESCE(MAX(number), 0) FROM _bifract_migrations;")
	for _, m := range pending {
		// Postgres runs a file whole: psql -c sends it as one implicit transaction,
		// so a failing statement leaves none of the file applied.
		want = append(want, m.SQL,
			fmt.Sprintf("INSERT INTO _bifract_migrations (number, name) VALUES (%d, '%s');", m.Number, m.Name))
	}
	if got := fake.sql(); fmt.Sprintf("%q", got) != fmt.Sprintf("%q", want) {
		t.Errorf("statements sent:\n%q\nwant:\n%q", got, want)
	}
	for _, c := range fake.calls() {
		if !strings.HasPrefix(c.joined(), "compose exec -T postgres psql -U bifract -d bifractdb -c ") {
			t.Errorf("unexpected invocation: docker %s", c.joined())
		}
	}
}

func TestRunPostgresMigrationsStopsAtFirstFailure(t *testing.T) {
	all, err := LoadMigrations(postgresMigrations, "migrations/postgres")
	if err != nil || len(all) < 3 {
		t.Fatalf("need at least three postgres migrations: %v", err)
	}
	first, broken := all[len(all)-2], all[len(all)-1]

	fake := newFakeExec(t,
		fakeRule{Match: []string{"SELECT COALESCE(MAX(number), 0)"}, Stdout: pgOut(all[len(all)-3].Number)},
		fakeRule{Match: []string{broken.SQL}, Stdout: []byte("ERROR:  boom"), Exit: 1},
	)
	n, err := RunPostgresMigrations(&DockerOps{Dir: t.TempDir()}, "bifract", "bifract")
	if err == nil || !strings.Contains(err.Error(), broken.Name) {
		t.Fatalf("err = %v, want a failure naming %s", err, broken.Name)
	}
	if n != 1 {
		t.Errorf("applied = %d, want 1 (the migration before the failure)", n)
	}
	for _, s := range fake.sql() {
		if strings.Contains(s, fmt.Sprintf("VALUES (%d,", broken.Number)) {
			t.Errorf("recorded the failed migration %s as applied", broken.Name)
		}
	}
	if !strings.Contains(strings.Join(fake.sql(), "\n"), fmt.Sprintf("VALUES (%d, '%s')", first.Number, first.Name)) {
		t.Errorf("did not record %s, which succeeded", first.Name)
	}
}

func TestRunPostgresMigrationsUpToDate(t *testing.T) {
	all, err := LoadMigrations(postgresMigrations, "migrations/postgres")
	if err != nil {
		t.Fatal(err)
	}
	fake := newFakeExec(t, fakeRule{Match: []string{"SELECT COALESCE"}, Stdout: pgOut(all[len(all)-1].Number)})
	n, err := RunPostgresMigrations(&DockerOps{Dir: t.TempDir()}, "bifract", "bifract")
	if err != nil || n != 0 {
		t.Fatalf("RunPostgresMigrations = %d, %v; want 0, nil", n, err)
	}
	if got := len(fake.calls()); got != 2 {
		t.Errorf("made %d calls on an up-to-date database, want 2 (create ledger, read it)", got)
	}
}

func TestRunPostgresMigrationsLedgerFailure(t *testing.T) {
	newFakeExec(t, fakeRule{Match: []string{"CREATE TABLE IF NOT EXISTS _bifract_migrations"}, Exit: 1})
	if _, err := RunPostgresMigrations(&DockerOps{Dir: t.TempDir()}, "bifract", "bifract"); err == nil ||
		!strings.Contains(err.Error(), "create migrations table") {
		t.Fatalf("err = %v, want the ledger creation failure", err)
	}
}

func TestSetMigrationBaseline(t *testing.T) {
	t.Run("stamps Postgres only", func(t *testing.T) {
		fake := newFakeExec(t)
		if err := SetMigrationBaseline(&DockerOps{Dir: t.TempDir()}, "bifract", "bifract"); err != nil {
			t.Fatal(err)
		}
		want := []string{
			createMigrationsTablePG,
			"INSERT INTO _bifract_migrations (number, name) VALUES (1, '001_initial') ON CONFLICT DO NOTHING;",
		}
		if got := fake.sql(); fmt.Sprintf("%q", got) != fmt.Sprintf("%q", want) {
			t.Errorf("statements:\n%q\nwant:\n%q", got, want)
		}
	})

	t.Run("a failure is reported", func(t *testing.T) {
		newFakeExec(t, fakeRule{Match: []string{"INSERT INTO _bifract_migrations"}, Exit: 1})
		err := SetMigrationBaseline(&DockerOps{Dir: t.TempDir()}, "bifract", "bifract")
		if err == nil || !strings.Contains(err.Error(), "pg baseline") {
			t.Errorf("err = %v, want the baseline failure", err)
		}
	})
}
