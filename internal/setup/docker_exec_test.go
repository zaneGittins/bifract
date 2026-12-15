package setup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A password on the command line is readable by every local user through ps for as
// long as the command runs, so it goes to clickhouse-client by environment instead.
func TestExecClickHouseKeepsPasswordOffCommandLine(t *testing.T) {
	bin := t.TempDir()
	script := "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > \"$(dirname \"$0\")/args\"\nprintf '%s' \"$CLICKHOUSE_PASSWORD\"\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":/usr/bin:/bin")

	out, err := (&DockerOps{Dir: t.TempDir()}).ExecClickHouse("default", "s3cret-pw", "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if out != "s3cret-pw" {
		t.Errorf("clickhouse-client did not receive the password by environment (got %q)", out)
	}
	args, _ := os.ReadFile(filepath.Join(bin, "args"))
	if strings.Contains(string(args), "s3cret-pw") {
		t.Errorf("password on the command line:\n%s", args)
	}
	if !strings.Contains(string(args), "-e\nCLICKHOUSE_PASSWORD\n") {
		t.Errorf("CLICKHOUSE_PASSWORD not forwarded into the container:\n%s", args)
	}
}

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

// The health check runs every few seconds for the life of the stack; the server's
// own CLICKHOUSE_PASSWORD environment authenticates it.
func TestClickHouseHealthCheckKeepsPasswordOffCommandLine(t *testing.T) {
	rendered, err := RenderDockerCompose(composeSetupConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(rendered, "\n") {
		if strings.Contains(line, "clickhouse-client") && strings.Contains(line, "--password") {
			t.Errorf("password on a health check command line: %s", strings.TrimSpace(line))
		}
	}
}
