package setup

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type githubRelease struct {
	TagName string `json:"tag_name"`
}

const latestReleaseURL = "https://api.github.com/repos/" + releaseRepo + "/releases/latest"

// CheckLatestSetupVersion queries the GitHub API for the latest bifract release tag.
func CheckLatestSetupVersion() (string, error) {
	return latestRelease(&http.Client{Timeout: 15 * time.Second}, latestReleaseURL)
}

func latestRelease(client *http.Client, url string) (string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return "", fmt.Errorf("check latest version: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GitHub API returned %d", resp.StatusCode)
	}

	var release githubRelease
	if err := json.NewDecoder(resp.Body).Decode(&release); err != nil {
		return "", fmt.Errorf("parse release: %w", err)
	}
	if release.TagName == "" {
		return "", fmt.Errorf("empty tag in release response")
	}
	return release.TagName, nil
}

type selfUpdater struct {
	latestURL  string
	client     *http.Client
	download   func(tag, asset, dest string) error
	executable func() (string, error)
	stdin      io.Reader
	reexec     func(path string, args []string) error
	exit       func(code int)
}

// SelfUpdate replaces this binary with the latest release, if newer, and re-runs the
// command with it. If an update occurs, it exits with the new binary's status and does
// not return. It returns nil to carry on with this binary (already current, update
// declined, or GitHub unreachable), and an error when a newer release exists but could
// not be installed: going ahead would upgrade to this older version instead.
func SelfUpdate(origArgs []string) error {
	dl := &http.Client{Timeout: 120 * time.Second}
	u := &selfUpdater{
		latestURL: latestReleaseURL,
		client:    &http.Client{Timeout: 15 * time.Second},
		download: func(tag, asset, dest string) error {
			return downloadSignedRelease(dl, tag, asset, dest)
		},
		executable: os.Executable,
		stdin:      os.Stdin,
		reexec:     reexecSelf,
		exit:       os.Exit,
	}
	return u.run(origArgs)
}

func (u *selfUpdater) run(origArgs []string) error {
	if Version == "dev" {
		return nil
	}

	printStep("Checking for bifract updates...")

	latest, err := latestRelease(u.client, u.latestURL)
	if err != nil {
		printWarn(fmt.Sprintf("Could not check for updates: %v", err))
		return nil
	}

	if CompareVersions(Version, latest) >= 0 {
		printDone(fmt.Sprintf("bifract is up to date (%s)", Version))
		return nil
	}

	fmt.Printf("[%s] %s %s -> %s\n",
		SuccessStyle.Render("+"),
		PromptStyle.Render("New bifract available:"),
		DimStyle.Render(Version),
		ValueStyle.Render(latest),
	)

	stay := fmt.Sprintf("or pass --skip-self-update to stay on %s", Version)
	execPath, err := u.executable()
	if err == nil {
		execPath, err = filepath.EvalSymlinks(execPath)
	}
	if err != nil {
		return fmt.Errorf("bifract %s is available, but this binary's path cannot be resolved: %v\n  Update it with install.sh, %s", latest, err, stay)
	}

	// Download next to the current binary, so the final rename is atomic. Creating the
	// file first proves the directory is writable before anything is asked or fetched.
	tmpPath := execPath + ".update"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return fmt.Errorf("bifract %s is available, but %s is not writable by this user\n"+
			"  Rerun with sudo, update the CLI with install.sh (curl -sfL https://docs.bifract.io/install.sh | sh), %s",
			latest, filepath.Dir(execPath), stay)
	}
	f.Close()
	defer os.Remove(tmpPath)

	fmt.Printf("    Update bifract before upgrading? [Y/n] ")
	answer, _ := bufio.NewReader(u.stdin).ReadString('\n')
	answer = strings.TrimSpace(strings.ToLower(answer))
	if answer != "" && answer != "y" && answer != "yes" {
		printDone(fmt.Sprintf("Continuing with bifract %s", Version))
		return nil
	}

	printStep("Downloading and verifying bifract " + latest + "...")
	asset := fmt.Sprintf("bifract-%s-%s", runtime.GOOS, runtime.GOARCH)
	if err := u.download(latest, asset, tmpPath); err != nil {
		abandonStep()
		if errors.Is(err, errReleaseAssetMissing) {
			return fmt.Errorf("bifract %s is still being published (%v)\n  Retry in a few minutes, %s", latest, err, stay)
		}
		return fmt.Errorf("bifract %s could not be verified, so it was not installed: %v\n  Retry, update with install.sh, %s", latest, err, stay)
	}

	if err := os.Rename(tmpPath, execPath); err != nil {
		abandonStep()
		return fmt.Errorf("bifract %s could not replace %s: %v\n  Rerun with sudo, update with install.sh, %s", latest, execPath, err, stay)
	}

	printDone("Updated bifract to " + latest)
	fmt.Println()

	// Re-run with the new binary; --skip-self-update prevents recursion.
	args := append(append([]string{}, origArgs[1:]...), "--skip-self-update")
	code := 0
	if err := u.reexec(execPath, args); err != nil {
		code = 1
		if exitErr, ok := err.(*exec.ExitError); ok {
			code = exitErr.ExitCode()
		}
	}
	u.exit(code)
	return nil
}

func reexecSelf(path string, args []string) error {
	cmd := exec.Command(path, args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
