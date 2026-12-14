package setup

import (
	"strings"
	"testing"
)

// A failed statement must say why. The exit status alone ("exit status 60") sent an
// operator to the server logs for what the client had already printed.
func TestExecErrorsCarryTheClientsMessage(t *testing.T) {
	newFakeExec(t,
		fakeRule{Cmd: "docker", Match: []string{"clickhouse-client"}, Stdout: []byte("Code: 60. DB::Exception: Could not find table: proc_lineage_mv. (UNKNOWN_TABLE)\n"), Exit: 60},
		fakeRule{Cmd: "docker", Match: []string{"psql"}, Stdout: []byte("ERROR:  column \"x\" does not exist\n"), Exit: 1},
	)
	d := &DockerOps{Dir: t.TempDir()}
	if _, err := d.ExecClickHouse("default", "s3cret-pw", "ALTER TABLE x"); err == nil ||
		!strings.Contains(err.Error(), "UNKNOWN_TABLE") || strings.Contains(err.Error(), "s3cret-pw") {
		t.Errorf("ClickHouse error = %v, want the client's message and no password", err)
	}
	if _, err := d.ExecPostgres("bifract", "bifract", "SELECT x"); err == nil ||
		!strings.Contains(err.Error(), `column "x" does not exist`) {
		t.Errorf("Postgres error = %v, want psql's message", err)
	}
}
