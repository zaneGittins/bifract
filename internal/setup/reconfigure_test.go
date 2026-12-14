package setup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runReconfigure(t *testing.T, dir string) (string, error) {
	t.Helper()
	var err error
	out := captureStdout(t, func() { err = RunReconfigure(dir) })
	return out, err
}

// Reconfigure re-renders from .env without changing the version, so a hand edit
// (here: switching to mTLS) reaches the running stack.
func TestRunReconfigureAppliesEditedEnv(t *testing.T) {
	cfg := installedConfig(t)
	cfg.CH = ClickHouseTarget{Backend: CHBackendExternal, Host: "ch.internal", Port: 9000}
	cfg.CH.Normalize()
	writeComposeInstall(t, cfg, "v1.1.0", map[string]string{
		"BIFRACT_OIDC_ISSUER_URL":            "https://sso.example.com",
		"BIFRACT_ARCHIVE_MAINTAIN_MEM_LIMIT": "2g",
		"BIFRACT_INGEST_QUEUE_SIZE":          "50000",
	})
	dir := cfg.InstallDir

	env := readFile(t, dir, ".env")
	env = strings.Replace(env, "BIFRACT_IP_ACCESS=restrict-app", "BIFRACT_IP_ACCESS=mtls-app", 1)
	env = strings.Replace(env, "BIFRACT_ALLOWED_IPS=10.0.0.0/8", "BIFRACT_ALLOWED_IPS=", 1)
	os.WriteFile(filepath.Join(dir, ".env"), []byte(env), 0600)

	fake := newFakeExec(t, runningStack)
	if _, err := runReconfigure(t, dir); err != nil {
		t.Fatal(err)
	}

	got := readEnv(t, dir)
	for k, want := range map[string]string{
		"BIFRACT_VERSION":         "v1.1.0",
		"BIFRACT_IP_ACCESS":       "mtls-app",
		"BIFRACT_PASSWORD_PEPPER": "pepper-value",
		"BIFRACT_OIDC_ISSUER_URL": "https://sso.example.com",
		"POSTGRES_PASSWORD":       "pg-pass",
		// Operator tuning the installer does not manage survives the rewrite.
		"BIFRACT_ARCHIVE_MAINTAIN_MEM_LIMIT": "2g",
		"BIFRACT_INGEST_QUEUE_SIZE":          "50000",
	} {
		if got[k] != want {
			t.Errorf("%s = %q, want %q", k, got[k], want)
		}
	}
	if TargetFromEnv(got) != cfg.CH {
		t.Errorf("external ClickHouse lost: %+v", TargetFromEnv(got))
	}
	parseCertPEM(t, []byte(readFile(t, dir, "caddy", "client-ca", "ca.pem")))
	if !strings.Contains(dockerCalls(fake), "compose up -d") {
		t.Errorf("running stack not recreated:\n%s", dockerCalls(fake))
	}
}

func TestRunReconfigureRefuses(t *testing.T) {
	withoutExternalCommands(t)
	tests := []struct {
		name    string
		files   map[string]string
		wantErr string
	}{
		{"no install", nil, "docker-compose.yml missing"},
		{"no env", map[string]string{"docker-compose.yml": ""}, "no .env file"},
		{"no credentials", map[string]string{"docker-compose.yml": "", ".env": "CLICKHOUSE_PASSWORD=x\n"}, "missing POSTGRES_PASSWORD"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, body := range tt.files {
				os.WriteFile(filepath.Join(dir, name), []byte(body), 0600)
			}
			if _, err := runReconfigure(t, dir); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

// editEnv applies replacements to an install's .env, as an operator would by hand.
func editEnv(t *testing.T, dir string, oldNew ...string) {
	t.Helper()
	env := readFile(t, dir, ".env")
	for i := 0; i < len(oldNew); i += 2 {
		if !strings.Contains(env, oldNew[i]) {
			t.Fatalf(".env has no %q", oldNew[i])
		}
		env = strings.Replace(env, oldNew[i], oldNew[i+1], 1)
	}
	os.WriteFile(filepath.Join(dir, ".env"), []byte(env), 0600)
}

const (
	caddyValidate = "compose exec -T caddy caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile"
	caddyReload   = "compose exec -T caddy caddy reload --config /etc/caddy/Caddyfile --adapter caddyfile --force"
	caddyRecreate = "compose up -d --force-recreate caddy"
)

// The Caddyfile is a single-file bind mount, so a changed one leaves the compose file
// as it was and `up -d` keeps the old Caddy running with its old config. An allowlist
// change must take effect when --reconfigure says it has.
func TestRunReconfigureReloadsCaddy(t *testing.T) {
	cfg := installedConfig(t)
	writeComposeInstall(t, cfg, "v1.1.0", nil)
	editEnv(t, cfg.InstallDir, "BIFRACT_ALLOWED_IPS=10.0.0.0/8", "BIFRACT_ALLOWED_IPS=192.0.2.1/32")
	fake := newFakeExec(t, runningStack)

	if _, err := runReconfigure(t, cfg.InstallDir); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(readFile(t, cfg.InstallDir, "caddy", "Caddyfile"), "192.0.2.1/32") {
		t.Fatal("Caddyfile not rewritten")
	}
	calls := dockerCalls(fake)
	up, validate, reload := strings.Index(calls, "compose up -d --remove-orphans"), strings.Index(calls, caddyValidate), strings.Index(calls, caddyReload)
	if up < 0 || validate < up || reload < validate {
		t.Errorf("want up, validate, reload in that order:\n%s", calls)
	}
	if strings.Contains(calls, caddyRecreate) {
		t.Errorf("recreated Caddy although the reload succeeded:\n%s", calls)
	}
}

func TestRunReconfigureLeavesUnchangedCaddyAlone(t *testing.T) {
	cfg := installedConfig(t)
	writeComposeInstall(t, cfg, "v1.1.0", nil)
	fake := newFakeExec(t, runningStack)

	if _, err := runReconfigure(t, cfg.InstallDir); err != nil {
		t.Fatal(err)
	}
	if calls := dockerCalls(fake); strings.Contains(calls, "caddy") {
		t.Errorf("touched Caddy with nothing to apply:\n%s", calls)
	}
}

func TestRunReconfigureCaddyFallbacks(t *testing.T) {
	setup := func(t *testing.T, rules ...fakeRule) (*fakeExec, string, error) {
		cfg := installedConfig(t)
		writeComposeInstall(t, cfg, "v1.1.0", nil)
		editEnv(t, cfg.InstallDir, "BIFRACT_ALLOWED_IPS=10.0.0.0/8", "BIFRACT_ALLOWED_IPS=192.0.2.1/32")
		fake := newFakeExec(t, append(rules, runningStack)...)
		out, err := runReconfigure(t, cfg.InstallDir)
		return fake, out, err
	}

	t.Run("reload fails, recreate applies it", func(t *testing.T) {
		fake, _, err := setup(t, fakeRule{Match: []string{"caddy reload"}, Stdout: []byte("admin endpoint disabled\n"), Exit: 1})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(dockerCalls(fake), caddyRecreate) {
			t.Errorf("did not fall back to recreating Caddy:\n%s", dockerCalls(fake))
		}
	})

	t.Run("neither works", func(t *testing.T) {
		_, _, err := setup(t,
			fakeRule{Match: []string{"caddy reload"}, Exit: 1},
			fakeRule{Match: []string{"--force-recreate caddy"}, Stdout: []byte("no such image\n"), Exit: 1})
		if err == nil || !strings.Contains(err.Error(), "no such image") || !strings.Contains(err.Error(), "Caddy") {
			t.Errorf("err = %v, want the failure to apply the Caddy config", err)
		}
	})

	// Recreating Caddy on a config it rejects would take the site down.
	t.Run("invalid config is reported, Caddy kept", func(t *testing.T) {
		fake, _, err := setup(t, fakeRule{Match: []string{"caddy validate"}, Stdout: []byte("Error: adapting config: unrecognized directive\n"), Exit: 1})
		if err == nil || !strings.Contains(err.Error(), "unrecognized directive") {
			t.Errorf("err = %v, want the validation failure", err)
		}
		calls := dockerCalls(fake)
		if strings.Contains(calls, caddyReload) || strings.Contains(calls, caddyRecreate) {
			t.Errorf("applied a config Caddy rejected:\n%s", calls)
		}
	})
}

// Switching to self-signed TLS by hand renders a Caddyfile that names certificate
// files; reconfigure has to create them, as install and upgrade do.
func TestRunReconfigureSwitchesToSelfSignedTLS(t *testing.T) {
	cfg := installedConfig(t)
	cfg.SSLMode = SSLLetsEncrypt
	cfg.SSLEmail = "ops@example.com"
	writeComposeInstall(t, cfg, "v1.1.0", nil)
	editEnv(t, cfg.InstallDir, "BIFRACT_SSL_MODE=letsencrypt", "BIFRACT_SSL_MODE=self-signed")
	fake := newFakeExec(t, runningStack)

	if _, err := runReconfigure(t, cfg.InstallDir); err != nil {
		t.Fatal(err)
	}
	parseCertPEM(t, []byte(readFile(t, cfg.InstallDir, "caddy", "certs", "cert.pem")))
	if !strings.Contains(dockerCalls(fake), caddyReload) {
		t.Errorf("TLS change not applied to the running Caddy:\n%s", dockerCalls(fake))
	}
}
