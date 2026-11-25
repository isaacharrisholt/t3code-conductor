package gateway

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

// T3 Connect reaches the gateway through a Cloudflare tunnel the relay provisions. The gateway
// runs cloudflared with the relay's connector token; the relay sets the tunnel's ingress to
// the gateway's loopback port remotely. Mirrors T3's ManagedEndpointRuntime and relayClient.

// The release T3 Code v0.1.12 pins, and the oldest one it accepts from elsewhere.
const (
	cloudflaredVersion    = "2026.10.4"
	cloudflaredMinVersion = "2026.10.03"
)

var cloudflaredAssets = map[string]struct{ name, sha256 string }{
	"darwin/arm64":  {"cloudflared-darwin-arm64.tgz", "68b6bc4080ac1330234db2a9002d07f98b000537a1bd531a687b660d4160fa7f"},
	"darwin/amd64":  {"cloudflared-darwin-amd64.tgz", "f11fbef4207d715892331917dafd437f032cf4b7137ed64dea3008338c1c613d"},
	"linux/arm64":   {"cloudflared-linux-arm64", "2b7203b4fb0ba28a0c1e12f8855ce2c25f76d266a8d5edafac5540b6812acff6"},
	"linux/amd64":   {"cloudflared-linux-amd64", "ae5e8add7884b0531d66bbca4570d1de491ff6da51e4ebe7eb160cdf241d9e42"},
	"windows/amd64": {"cloudflared-windows-amd64.exe", "411b16d40c8d872243efeb52c550053d00af0a8a97fbb32e730fb8aba429eaa8"},
	"windows/arm64": {"cloudflared-windows-amd64.exe", "411b16d40c8d872243efeb52c550053d00af0a8a97fbb32e730fb8aba429eaa8"},
}

type tunnel struct {
	log *slog.Logger
	// Where the gateway installs cloudflared.
	toolsDir string

	installMu sync.Mutex

	mu          sync.Mutex
	token       string
	cancel      context.CancelFunc
	done        chan struct{}
	pid         int
	config      RuntimeConfig
	connections int
	metricsAddr string
	protocol    string
}

func newTunnel(log *slog.Logger, toolsDir string) *tunnel {
	return &tunnel{log: log, toolsDir: toolsDir}
}

func (t *tunnel) managedPath() string {
	name := "cloudflared"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(t.toolsDir, "cloudflared", cloudflaredVersion, runtime.GOOS+"-"+runtime.GOARCH, name)
}

// relayClientStatus is what cloud.getRelayClientStatus answers.
func (t *tunnel) relayClientStatus() map[string]any {
	if path, source, version, ok := t.resolve(); ok {
		return map[string]any{"status": "available", "executablePath": path, "source": source, "version": version}
	}
	if _, supported := cloudflaredAssets[runtime.GOOS+"/"+runtime.GOARCH]; !supported && os.Getenv("T3CODE_CLOUDFLARED_PATH") == "" {
		return map[string]any{"status": "unsupported", "platform": runtime.GOOS, "arch": runtime.GOARCH, "version": cloudflaredVersion}
	}
	return map[string]any{"status": "missing", "version": cloudflaredVersion}
}

// resolve finds cloudflared: an explicit path, the one the gateway installed, then PATH.
func (t *tunnel) resolve() (path, source, version string, ok bool) {
	if override := os.Getenv("T3CODE_CLOUDFLARED_PATH"); override != "" {
		// A missing override is an error, not a reason to pick another binary.
		if _, err := os.Stat(override); err != nil {
			return "", "", "", false
		}
		return override, "override", cloudflaredVersion, true
	}
	if _, err := os.Stat(t.managedPath()); err == nil {
		return t.managedPath(), "managed", cloudflaredVersion, true
	}
	if found, err := exec.LookPath("cloudflared"); err == nil {
		if version := cloudflaredVersionOf(found); version != "" && version >= cloudflaredMinVersion {
			return found, "path", version, true
		}
	}
	return "", "", "", false
}

var cloudflaredVersionPattern = regexp.MustCompile(`version (\d{4}\.\d+\.\d+)`)

// cloudflaredVersionOf asks a binary its version. Versions are dates, so they compare as text
// once the month and day are two digits.
func cloudflaredVersionOf(path string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "version").CombinedOutput()
	if err != nil {
		return ""
	}
	m := cloudflaredVersionPattern.FindStringSubmatch(string(out))
	if m == nil {
		return ""
	}
	var year, month, day int
	if _, err := fmt.Sscanf(m[1], "%d.%d.%d", &year, &month, &day); err != nil {
		return ""
	}
	return fmt.Sprintf("%d.%02d.%02d", year, month, day)
}

type installError struct {
	reason, message string
}

func (e *installError) Error() string { return e.message }

// install downloads the pinned cloudflared release, checks its digest and puts it where
// resolve finds it. progress receives T3's install stages.
func (t *tunnel) install(ctx context.Context, progress func(stage string)) error {
	t.installMu.Lock()
	defer t.installMu.Unlock()
	progress("checking")
	if _, _, _, ok := t.resolve(); ok {
		return nil
	}
	if os.Getenv("T3CODE_CLOUDFLARED_PATH") != "" {
		return &installError{"override_missing", "T3CODE_CLOUDFLARED_PATH names a file that does not exist."}
	}
	asset, ok := cloudflaredAssets[runtime.GOOS+"/"+runtime.GOARCH]
	if !ok {
		return &installError{"unsupported_platform", "Cloudflare publishes no cloudflared for this platform."}
	}
	progress("downloading")
	url := "https://github.com/cloudflare/cloudflared/releases/download/" + cloudflaredVersion + "/" + asset.name
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return &installError{"download_failed", err.Error()}
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return &installError{"download_failed", "Could not download cloudflared: " + err.Error()}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return &installError{"download_failed", fmt.Sprintf("Downloading cloudflared answered HTTP %d.", res.StatusCode)}
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 200<<20))
	if err != nil {
		return &installError{"download_failed", "The cloudflared download was cut off."}
	}
	progress("verifying")
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != asset.sha256 {
		return &installError{"invalid_checksum", "The cloudflared download did not match its published checksum."}
	}
	progress("installing")
	binary := data
	if strings.HasSuffix(asset.name, ".tgz") {
		if binary, err = extractCloudflared(data); err != nil {
			return &installError{"write_failed", "Could not unpack cloudflared: " + err.Error()}
		}
	}
	target := t.managedPath()
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return &installError{"write_failed", err.Error()}
	}
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, binary, 0o755); err != nil {
		return &installError{"write_failed", err.Error()}
	}
	progress("validating")
	if version := cloudflaredVersionOf(tmp); version != "2026.10.04" {
		os.Remove(tmp)
		return &installError{"validation_failed", "The installed cloudflared did not report version " + cloudflaredVersion + "."}
	}
	progress("activating")
	if err := os.Rename(tmp, target); err != nil {
		return &installError{"write_failed", err.Error()}
	}
	t.log.Info("installed cloudflared", "path", target)
	return nil
}

func extractCloudflared(tgz []byte) ([]byte, error) {
	gz, err := gzip.NewReader(strings.NewReader(string(tgz)))
	if err != nil {
		return nil, err
	}
	tr := tar.NewReader(gz)
	for {
		header, err := tr.Next()
		if err != nil {
			return nil, errors.New("no cloudflared in the archive")
		}
		if filepath.Base(header.Name) == "cloudflared" && header.Typeflag == tar.TypeReg {
			return io.ReadAll(io.LimitReader(tr, 200<<20))
		}
	}
}

// start runs cloudflared for a runtime config, replacing any other. Starting the same config
// again does nothing.
func (t *tunnel) start(config RuntimeConfig) error {
	path, _, _, ok := t.resolve()
	if !ok {
		return errors.New("cloudflared is not installed")
	}
	t.mu.Lock()
	if t.cancel != nil && t.token == config.ConnectorToken {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()
	t.stop()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.mu.Lock()
	t.token, t.cancel, t.done, t.config = config.ConnectorToken, cancel, done, config
	t.mu.Unlock()
	go t.supervise(ctx, path, config.ConnectorToken, done)
	return nil
}

// supervise keeps cloudflared running, restarting it with a growing delay when it exits.
func (t *tunnel) supervise(ctx context.Context, path, token string, done chan struct{}) {
	defer close(done)
	delay := time.Duration(0)
	for {
		startedAt := time.Now()
		if err := t.runOnce(ctx, path, token); err != nil && ctx.Err() == nil {
			t.log.Warn("cloudflared stopped", "error", err)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(startedAt) > 30*time.Second {
			delay = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(max(delay*2, time.Second), time.Minute)
	}
}

var (
	metricsPattern  = regexp.MustCompile(`Starting metrics server on (\S+)/metrics`)
	protocolPattern = regexp.MustCompile(`protocol=(\w+)`)
)

func (t *tunnel) runOnce(ctx context.Context, path, token string) error {
	cmd := exec.CommandContext(ctx, path, "tunnel", "--no-autoupdate", "--loglevel", "info", "--output", "default", "--metrics", "127.0.0.1:0", "run")
	// The token goes in the environment, never on the command line.
	cmd.Env = append(os.Environ(), "TUNNEL_TOKEN="+token)
	cmd.Cancel = func() error {
		if runtime.GOOS == "windows" {
			return cmd.Process.Kill()
		}
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	cmd.WaitDelay = 5 * time.Second
	output, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return err
	}
	t.mu.Lock()
	t.pid, t.connections, t.metricsAddr, t.protocol = cmd.Process.Pid, 0, "", ""
	t.mu.Unlock()
	scanner := bufio.NewScanner(output)
	for scanner.Scan() {
		line := scanner.Text()
		t.mu.Lock()
		if m := metricsPattern.FindStringSubmatch(line); m != nil {
			t.metricsAddr = m[1]
		}
		if strings.Contains(line, "Registered tunnel connection") {
			t.connections++
			if m := protocolPattern.FindStringSubmatch(line); m != nil {
				t.protocol = m[1]
			}
		}
		t.mu.Unlock()
		t.log.Debug("cloudflared", "line", strings.ReplaceAll(line, token, "<redacted>"))
	}
	err = cmd.Wait()
	t.mu.Lock()
	t.pid, t.connections = 0, 0
	t.mu.Unlock()
	return err
}

func (t *tunnel) stop() {
	t.mu.Lock()
	cancel, done := t.cancel, t.done
	t.cancel, t.done, t.token = nil, nil, ""
	t.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// status is the runtime status T3's relay-config answer carries.
func (t *tunnel) status() map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cancel == nil {
		return map[string]any{"status": "disabled"}
	}
	status := map[string]any{"status": "running", "providerKind": "cloudflare_tunnel", "pid": t.pid}
	if t.config.TunnelID != "" {
		status["tunnelId"] = t.config.TunnelID
	}
	if t.config.TunnelName != "" {
		status["tunnelName"] = t.config.TunnelName
	}
	return status
}

func (t *tunnel) running() (connections int, protocol string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.connections, t.protocol, t.cancel != nil && t.pid != 0
}

// hostname reads the tunnel's public hostname from cloudflared's metrics server, which holds
// the ingress the relay configured.
func (t *tunnel) hostname(ctx context.Context) string {
	t.mu.Lock()
	addr := t.metricsAddr
	t.mu.Unlock()
	if addr == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/config", nil)
	if err != nil {
		return ""
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return ""
	}
	defer res.Body.Close()
	var body struct {
		Config struct {
			Ingress []struct {
				Hostname string `json:"hostname"`
			} `json:"ingress"`
		} `json:"config"`
	}
	if json.NewDecoder(res.Body).Decode(&body) != nil {
		return ""
	}
	for _, rule := range body.Config.Ingress {
		if rule.Hostname != "" {
			return rule.Hostname
		}
	}
	return ""
}
