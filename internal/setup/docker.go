package setup

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

type DockerOps struct {
	Dir string
}

func (d *DockerOps) compose(args ...string) *exec.Cmd {
	cmd := exec.Command("docker", append([]string{"compose"}, args...)...)
	cmd.Dir = d.Dir
	return cmd
}

// Pull fetches the stack's images. A dev tag names an image built from source,
// which is on no registry, so only images missing locally are pulled.
func (d *DockerOps) Pull(imageTag string) error {
	args := []string{"pull"}
	if imageTag == "dev" {
		args = append(args, "--policy", "missing")
	}
	cmd := d.compose(args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func (d *DockerOps) Up() (string, error) {
	out, err := d.compose("up", "-d", "--remove-orphans").CombinedOutput()
	return string(out), err
}

// StartPostgres starts only the postgres service and waits for its health check.
func (d *DockerOps) StartPostgres() (string, error) {
	out, err := d.compose("up", "-d", "--wait", "postgres").CombinedOutput()
	return string(out), err
}

// ReloadCaddy applies the Caddyfile on disk to the running Caddy. A config Caddy
// rejects is reported and the running one kept; if a graceful reload fails, the
// container is recreated, which reads the config fresh.
func (d *DockerOps) ReloadCaddy() error {
	cfg := []string{"--config", "/etc/caddy/Caddyfile", "--adapter", "caddyfile"}
	if out, err := d.compose(append([]string{"exec", "-T", "caddy", "caddy", "validate"}, cfg...)...).CombinedOutput(); err != nil {
		return fmt.Errorf("the new Caddyfile does not validate, so Caddy keeps its running config: %w", withOutput(err, out))
	}
	reloadOut, reloadErr := d.compose(append(append([]string{"exec", "-T", "caddy", "caddy", "reload"}, cfg...), "--force")...).CombinedOutput()
	if reloadErr == nil {
		return nil
	}
	if out, err := d.compose("up", "-d", "--force-recreate", "caddy").CombinedOutput(); err != nil {
		return fmt.Errorf("could not apply the new Caddyfile: reload failed (%v) and recreating Caddy failed: %w\n  Run 'docker compose up -d --force-recreate caddy' in %s",
			withOutput(reloadErr, reloadOut), withOutput(err, out), d.Dir)
	}
	return nil
}

func (d *DockerOps) Down() (string, error) {
	out, err := d.compose("down", "--remove-orphans").CombinedOutput()
	return string(out), err
}

func (d *DockerOps) IsRunning() bool {
	out, err := d.compose("ps", "--status", "running", "-q").Output()
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(out)) != ""
}

// HealthCheck polls Docker's native health status for the bifract container.
// The bifract service has a HEALTHCHECK in docker-compose that calls the binary's
// built-in -healthcheck flag, so we just wait for Docker to report "healthy".
func (d *DockerOps) HealthCheck(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("health check timed out after %s", timeout)
		case <-ticker.C:
			out, err := exec.Command("docker", "inspect", "--format", "{{.State.Health.Status}}", "bifract-app").Output()
			if err != nil {
				continue
			}
			if strings.TrimSpace(string(out)) == "healthy" {
				return nil
			}
		}
	}
}

// CheckImageAvailable verifies that a container image exists on the registry
// using docker manifest inspect (a lightweight metadata-only check).
func CheckImageAvailable(image string) error {
	out, err := exec.Command("docker", "manifest", "inspect", image).CombinedOutput()
	if err != nil {
		return fmt.Errorf("image %s not available: %s", image, strings.TrimSpace(string(out)))
	}
	return nil
}

// BifractImage returns the full ghcr image reference for the given version tag.
func BifractImage(tag string) string {
	return fmt.Sprintf("ghcr.io/zanegittins/bifract:%s", tag)
}

// ExecSQL runs a SQL command inside a running container via docker compose exec.
func (d *DockerOps) ExecPostgres(user, db, sql string) (string, error) {
	out, err := d.compose("exec", "-T", "postgres", "psql", "-U", user, "-d", db, "-c", sql).CombinedOutput()
	return string(out), withOutput(err, out)
}

// withOutput attaches what the client printed to its exit error, since that is where
// psql and clickhouse-client say what went wrong.
func withOutput(err error, out []byte) error {
	if err == nil {
		return nil
	}
	if msg := strings.TrimSpace(string(out)); msg != "" {
		return fmt.Errorf("%w: %s", err, msg)
	}
	return err
}

// ExecPostgresTuples runs a query and returns rows only, pipe-separated and
// unaligned, so callers can parse them without stripping psql's table borders.
func (d *DockerOps) ExecPostgresTuples(user, db, sql string) (string, error) {
	out, err := d.compose("exec", "-T", "postgres", "psql", "-U", user, "-d", db, "-tAc", sql).CombinedOutput()
	return string(out), err
}

// ExecPostgresDump runs pg_dump inside the postgres container and returns the output.
func (d *DockerOps) ExecPostgresDump(user, db string) ([]byte, error) {
	cmd := d.compose("exec", "-T", "postgres", "pg_dump", "-U", user, "-d", db, "-Fc")
	return cmd.Output()
}

// ExecPostgresRestore pipes data to pg_restore inside the postgres container,
// in one transaction so a failure leaves the database as it was.
func (d *DockerOps) ExecPostgresRestore(user, db string, data io.Reader) (string, error) {
	cmd := d.compose("exec", "-T", "postgres", "pg_restore", "-U", user, "-d", db, "--clean", "--if-exists", "--single-transaction", "--exit-on-error")
	cmd.Stdin = data
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		return stderr.String(), err
	}
	return "", nil
}

func (d *DockerOps) ExecClickHouse(user, password, sql string) (string, error) {
	// --database logs: migration bodies use unqualified table names (ALTER TABLE
	// logs, CREATE TABLE logs_hot) that must resolve against the logs database, not
	// the client's default. Fully-qualified bookkeeping statements are unaffected.
	// receive_timeout is raised over the 300s client default: a large DROP ... SYNC
	// exceeds it and the client dies while the server keeps working. The password
	// goes by environment, since ps shows a command line to every local user.
	cmd := d.compose("exec", "-T", "-e", "CLICKHOUSE_PASSWORD", "clickhouse", "clickhouse-client",
		"--user", user, "--database", "logs",
		"--receive_timeout", chClientTimeoutSec, "--send_timeout", chClientTimeoutSec,
		"--query", sql)
	cmd.Env = append(os.Environ(), "CLICKHOUSE_PASSWORD="+password)
	out, err := cmd.CombinedOutput()
	msg := out
	if password != "" {
		msg = bytes.ReplaceAll(out, []byte(password), []byte("***"))
	}
	return string(out), withOutput(err, msg)
}
