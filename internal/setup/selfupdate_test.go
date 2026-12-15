package setup

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeUpdater answers the latest-release lookup with latest and installs a fake
// binary at a temp path; download is what the signed download does.
func fakeUpdater(t *testing.T, latest string, download func(tag, asset, dest string) error) (*selfUpdater, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"tag_name": %q}`, latest)
	}))
	t.Cleanup(srv.Close)
	exe := filepath.Join(t.TempDir(), "bifract")
	if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	if download == nil {
		download = func(tag, asset, dest string) error { return os.WriteFile(dest, []byte("new"), 0o755) }
	}
	return &selfUpdater{
		latestURL:  srv.URL,
		client:     srv.Client(),
		download:   download,
		executable: func() (string, error) { return exe, nil },
		stdin:      strings.NewReader("\n"),
		reexec:     func(string, []string) error { return nil },
		exit:       func(code int) { t.Errorf("exited %d", code) },
	}, exe
}

func TestSelfUpdateInstallsVerifiedRelease(t *testing.T) {
	setVersion(t, "v1.0.0")
	u, exe := fakeUpdater(t, "v1.1.0", nil)
	var reexecArgs []string
	u.reexec = func(path string, args []string) error { reexecArgs = args; return nil }
	exited := -1
	u.exit = func(code int) { exited = code }

	var err error
	captureStdout(t, func() { err = u.run([]string{"bifract", "--upgrade"}) })
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, exe); got != "new" {
		t.Errorf("binary = %q, want the downloaded release", got)
	}
	if strings.Join(reexecArgs, " ") != "--upgrade --skip-self-update" {
		t.Errorf("re-exec args = %q", reexecArgs)
	}
	if exited != 0 {
		t.Errorf("exit code = %d, want the new binary's 0", exited)
	}
}

// Carrying on with the old CLI after a newer release was found upgrades to the old
// version, and on an install already there reports "Already up to date": a false
// success. Each failure stops instead, naming the release and the way forward.
func TestSelfUpdateStopsWhenItCannotUpdate(t *testing.T) {
	tests := []struct {
		name     string
		download func(tag, asset, dest string) error
		readOnly bool
		want     []string
	}{
		{
			name:     "binary not writable",
			readOnly: true,
			want:     []string{"v1.1.0", "sudo", "install.sh", "--skip-self-update"},
		},
		{
			name: "release still publishing",
			download: func(tag, asset, dest string) error {
				return fmt.Errorf("GET .../checksums.txt returned 404: %w", errReleaseAssetMissing)
			},
			want: []string{"v1.1.0", "still being published", "--skip-self-update"},
		},
		{
			name: "verification fails",
			download: func(tag, asset, dest string) error {
				return errors.New("verify checksums.txt signature: certificate identity mismatch")
			},
			want: []string{"v1.1.0", "certificate identity mismatch", "--skip-self-update"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setVersion(t, "v1.0.0")
			u, exe := fakeUpdater(t, "v1.1.0", tt.download)
			if tt.readOnly {
				if os.Geteuid() == 0 {
					t.Skip("root writes through directory permissions")
				}
				dir := filepath.Dir(exe)
				os.Chmod(dir, 0o555)
				t.Cleanup(func() { os.Chmod(dir, 0o755) })
			}
			u.reexec = func(string, []string) error { t.Error("re-exec'd after a failed update"); return nil }

			var err error
			captureStdout(t, func() { err = u.run([]string{"bifract", "--upgrade"}) })
			if err == nil {
				t.Fatal("continued with the old CLI")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("err does not mention %q:\n%v", w, err)
				}
			}
			if got := readFile(t, exe); got != "old" {
				t.Errorf("binary changed to %q", got)
			}
			if _, statErr := os.Stat(exe + ".update"); !os.IsNotExist(statErr) {
				t.Error("left the partial download behind")
			}
		})
	}
}

func TestSelfUpdateContinues(t *testing.T) {
	t.Run("current", func(t *testing.T) {
		setVersion(t, "v1.1.0")
		u, _ := fakeUpdater(t, "v1.1.0", func(string, string, string) error { t.Error("downloaded"); return nil })
		var err error
		captureStdout(t, func() { err = u.run([]string{"bifract", "--upgrade"}) })
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("declined", func(t *testing.T) {
		setVersion(t, "v1.0.0")
		u, _ := fakeUpdater(t, "v1.1.0", func(string, string, string) error { t.Error("downloaded"); return nil })
		u.stdin = strings.NewReader("n\n")
		var err error
		captureStdout(t, func() { err = u.run([]string{"bifract", "--upgrade"}) })
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("lookup fails", func(t *testing.T) {
		setVersion(t, "v1.0.0")
		u, _ := fakeUpdater(t, "v1.1.0", nil)
		u.latestURL = "http://127.0.0.1:1/unreachable"
		var err error
		captureStdout(t, func() { err = u.run([]string{"bifract", "--upgrade"}) })
		if err != nil {
			t.Fatalf("an unreachable GitHub stopped the upgrade: %v", err)
		}
	})
}

// A release's assets are uploaded after the release itself is published, so for a
// few minutes /releases/latest names a tag whose files return 404.
func TestReleaseDownloadsReportMissingAssets(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	if _, err := fetchSmall(srv.Client(), srv.URL+"/checksums.txt"); !errors.Is(err, errReleaseAssetMissing) {
		t.Errorf("fetchSmall: %v, want errReleaseAssetMissing", err)
	}
	dest := filepath.Join(t.TempDir(), "bin")
	if err := downloadVerified(srv.Client(), srv.URL+"/bifract-linux-amd64", dest, "00"); !errors.Is(err, errReleaseAssetMissing) {
		t.Errorf("downloadVerified: %v, want errReleaseAssetMissing", err)
	}
}
