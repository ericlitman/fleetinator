package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/sandbox"
	"github.com/ericlitman/fleetinator/internal/telemetry"
	"golang.org/x/sys/unix"
)

const (
	volumeRoot      = sandbox.VolumeRoot
	socketRoot      = "/run/fleetinator-unfret"
	containerPrefix = "fleetinator-unfret-"
	volumeHelper    = "/usr/local/libexec/fleetinator-sandbox-volume.sh"
	canaryImage     = "alpine@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf"

	maxExecBody   = 4 << 20
	maxExecOutput = 1 << 20
)

type sandboxSupervisor struct {
	agent   *Agent
	mu      sync.Mutex
	boxes   map[string]*linuxSandbox
	locks   SlotLocks
	boot    string
	adopted bool
	ready   bool
	failure string
}

type linuxSandbox struct {
	telemetry.SandboxReport
	settled bool
	mu      sync.Mutex
	lock    *SlotLock
	proxy   *sandbox.Proxy
	policy  sandbox.Policy
}

func (a *Agent) sandboxRoutes(ctx context.Context, mux *http.ServeMux) {
	m := &sandboxSupervisor{agent: a, boxes: make(map[string]*linuxSandbox)}
	a.sandboxes = m.report
	routes := http.NewServeMux()
	routes.HandleFunc("POST /agent/v1/sandboxes", m.create)
	routes.HandleFunc("GET /agent/v1/sandboxes/{id}", m.handle)
	routes.HandleFunc("DELETE /agent/v1/sandboxes/{id}", m.handle)
	routes.HandleFunc("POST /agent/v1/sandboxes/{id}/exec", m.handle)
	routes.HandleFunc("PATCH /agent/v1/sandboxes/{id}/network", m.handle)
	routes.HandleFunc("/agent/v1/sandboxes/{id}/proxy/{rest...}", m.handle)
	handle := func(w http.ResponseWriter, r *http.Request) {
		token, ok := auth.BearerToken(r)
		if !ok || !auth.ConstantTimeEqual(token, a.cfg.Token) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		routes.ServeHTTP(w, r)
	}
	mux.HandleFunc("/agent/v1/sandboxes", handle)
	mux.HandleFunc("/agent/v1/sandboxes/", handle)
	go m.start(ctx)
}

func (m *sandboxSupervisor) report(ctx context.Context, rep *telemetry.HostReport) {
	m.mu.Lock()
	rep.RunscReady, rep.RunscError = m.ready, m.failure
	var boxes []*linuxSandbox
	for _, b := range m.boxes {
		if b.settled {
			boxes = append(boxes, b)
		}
	}
	m.mu.Unlock()
	if rep.RunscReady && len(rep.Disks) > 0 {
		rep.Disks = append(rep.Disks, telemetry.CollectDisks([]string{volumeRoot})...)
	}
	if len(boxes) == 0 {
		return
	}
	fail := func(err error) {
		rep.RunscReady, rep.RunscError = false, err.Error()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(probeCtx, "docker", "ps", "--filter", "label=fleetinator.sandbox.id", "--format", `{{.Label "fleetinator.sandbox.id"}}`).Output()
	if err != nil {
		fail(fmt.Errorf("list running sandboxes: %w", err))
		return
	}
	running := strings.Fields(string(out))
	for _, b := range boxes {
		if slices.Contains(running, b.ID) {
			rep.Sandboxes = append(rep.Sandboxes, b.SandboxReport)
			continue
		}
		b.mu.Lock()
		if b.lock != nil {
			if err := m.destroy(b); err != nil {
				fail(fmt.Errorf("remove exited sandbox %s: %w", b.ID, err))
			} else {
				m.confirm(ctx, b)
			}
		}
		b.mu.Unlock()
	}
}

func (m *sandboxSupervisor) confirm(ctx context.Context, b *linuxSandbox) {
	if err := m.agent.confirmExit(ctx, b.WorkerID); err != nil {
		m.agent.log.Warn("confirm exit failed", "worker", b.WorkerID, "err", err)
	}
}

func (m *sandboxSupervisor) start(ctx context.Context) {
	if _, err := os.Lstat(socketRoot); errors.Is(err, os.ErrNotExist) {
		return
	}
	err := m.adopt(ctx)
	m.mu.Lock()
	m.adopted = err == nil
	m.mu.Unlock()
	if err == nil {
		err = canary(ctx)
	}
	m.mu.Lock()
	m.ready = err == nil
	if err != nil {
		m.failure = err.Error()
	}
	m.mu.Unlock()
	<-ctx.Done()
	m.mu.Lock()
	boxes := m.boxes
	m.boxes = make(map[string]*linuxSandbox)
	m.ready = false
	m.mu.Unlock()
	for _, b := range boxes {
		b.mu.Lock()
		if b.proxy != nil {
			_ = b.proxy.Close()
		}
		if b.lock != nil {
			_ = b.lock.Release()
			b.lock = nil
		}
		b.mu.Unlock()
	}
}

func canary(ctx context.Context) error {
	if err := exec.CommandContext(ctx, "sudo", "-n", volumeHelper, "check").Run(); err != nil {
		return fmt.Errorf("sandbox volume helper: %w", err)
	}
	if err := exec.CommandContext(ctx, "docker", "run", "--rm", "--pull=never", "--runtime=runsc-unfret", "--network=none", canaryImage, "/bin/true").Run(); err != nil {
		return fmt.Errorf("runsc-unfret canary: %w", err)
	}
	return nil
}

func (m *sandboxSupervisor) adopt(ctx context.Context) error {
	var st unix.Stat_t
	if err := unix.Lstat(socketRoot, &st); err != nil {
		return err
	}
	if st.Mode&(unix.S_IFMT|0777) != unix.S_IFDIR|0700 || st.Uid != uint32(os.Geteuid()) {
		return errors.New("sandbox socket directory requires agent ownership and mode 0700")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(volumeRoot, &fs); err != nil {
		return err
	}
	if fs.Type == unix.BTRFS_SUPER_MAGIC {
		_ = exec.CommandContext(ctx, "chattr", "+C", volumeRoot).Run()
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	m.boot = strings.TrimSpace(string(boot))
	m.locks = NewSlotLocks(home)
	format := `{{.State}} {{.Label "fleetinator.sandbox.id"}} {{.Label "fleetinator.worker.id"}} {{.Label "fleetinator.lease.id"}} {{.Label "fleetinator.slot.index"}} {{.Label "fleetinator.boot.id"}}`
	out, err := exec.CommandContext(ctx, "docker", "ps", "-a", "--filter", "label=fleetinator.sandbox.id", "--format", format).Output()
	if err != nil {
		return fmt.Errorf("list sandboxes: %w", err)
	}
	for line := range strings.Lines(string(out)) {
		f := strings.Fields(line)
		if len(f) != 6 || !sandbox.ID.MatchString(f[1]) || !workerID.MatchString(f[2]) {
			return errors.New("invalid sandbox labels")
		}
		index, err := strconv.Atoi(f[4])
		if err != nil {
			return err
		}
		b := &linuxSandbox{SandboxReport: telemetry.SandboxReport{ID: f[1], WorkerIdentity: telemetry.WorkerIdentity{WorkerID: f[2], LeaseID: f[3], Host: m.agent.cfg.Host, BootID: f[5], SlotIndex: index}}}
		if f[0] != "running" || b.BootID != m.boot {
			if err := b.remove(); err != nil {
				return err
			}
			m.confirm(ctx, b)
			continue
		}
		if err := m.claim(b); err != nil {
			return err
		}
		err = b.listen()
		if err == nil {
			err = b.loadPolicy()
		}
		if err != nil {
			_ = b.lock.Release()
			return err
		}
		b.settled = true
		m.mu.Lock()
		m.boxes[b.ID] = b
		m.mu.Unlock()
	}
	entries, err := os.ReadDir(volumeRoot)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id := strings.TrimSuffix(entry.Name(), ".img")
		m.mu.Lock()
		exists := m.boxes[id] != nil
		m.mu.Unlock()
		if sandbox.ID.MatchString(id) && !exists {
			if err := removeVolume(id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *sandboxSupervisor) claim(b *linuxSandbox) error {
	lock, err := m.locks.Acquire("unfret-linux", b.SlotIndex, LeaseMeta{LeaseID: b.LeaseID, WorkerID: b.WorkerID})
	b.lock = lock
	return err
}

func (b *linuxSandbox) listen() error {
	dir := filepath.Join(socketRoot, b.ID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0755); err != nil {
		return err
	}
	p, err := sandbox.ListenUnix(filepath.Join(dir, "egress.sock"))
	b.proxy = p
	return err
}

func (b *linuxSandbox) policyPath() string { return filepath.Join(volumeRoot, b.ID, "policy.json") }

func (b *linuxSandbox) loadPolicy() error {
	data, err := os.ReadFile(b.policyPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &b.policy); err != nil {
		return err
	}
	return b.proxy.SetPolicy(b.policy)
}

func (b *linuxSandbox) setPolicy(policy sandbox.Policy) error {
	data, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	b.policy = policy
	return errors.Join(
		os.WriteFile(b.policyPath()+".tmp", data, 0600),
		os.Rename(b.policyPath()+".tmp", b.policyPath()),
		b.proxy.SetPolicy(policy),
	)
}

func (b *linuxSandbox) launch(req sandbox.Create) error {
	base := filepath.Join(volumeRoot, b.ID)
	img, mnt := base+".img", filepath.Join(base, "mnt")
	if err := os.MkdirAll(mnt, 0700); err != nil {
		return err
	}
	if err := exec.Command("fallocate", "-l", strconv.Itoa(req.DiskGB)+"G", img).Run(); err != nil {
		return fmt.Errorf("preallocate volume: %w", err)
	}
	if err := exec.Command("mkfs.ext4", "-q", "-F", "-m", "0", "-E", "nodiscard", img).Run(); err != nil {
		return fmt.Errorf("format volume: %w", err)
	}
	if err := exec.Command("sudo", "-n", volumeHelper, "mount", b.ID).Run(); err != nil {
		return fmt.Errorf("mount volume: %w", err)
	}
	if err := b.listen(); err != nil {
		return err
	}
	run := filepath.Join(socketRoot, b.ID)
	for name, content := range map[string]string{"hosts": "127.0.0.1 localhost\n::1 localhost\n", "hostname": "sandbox\n", "resolv.conf": ""} {
		path := filepath.Join(run, name)
		if err := errors.Join(os.WriteFile(path, []byte(content), 0644), os.Chmod(path, 0644)); err != nil {
			return err
		}
	}
	return exec.Command("docker", "run", "-d", "--pull=never", "--name", containerPrefix+b.ID,
		"--runtime=runsc-unfret", "--network=none", "--cgroup-parent=unfret-sandboxes.slice",
		"--log-driver=json-file", "--log-opt=max-size=10m", "--log-opt=max-file=1",
		fmt.Sprintf("--cpus=%g", req.CPU), fmt.Sprintf("--memory=%gg", req.Memory),
		"--label", "fleetinator.sandbox.id="+b.ID, "--label", "fleetinator.worker.id="+b.WorkerID,
		"--label", "fleetinator.lease.id="+b.LeaseID, "--label", "fleetinator.slot.index="+strconv.Itoa(b.SlotIndex),
		"--label", "fleetinator.boot.id="+b.BootID, "-e", "RUNNER_SOCKET=/tmp/runner.sock",
		"-v", mnt+"/unfret:/home/node/unfret", "-v", mnt+"/tmp:/tmp", "-v", mnt+"/var-tmp:/var/tmp",
		"-v", run+":/run/unfret:ro", "-v", run+"/hosts:/etc/hosts:ro",
		"-v", run+"/hostname:/etc/hostname:ro", "-v", run+"/resolv.conf:/etc/resolv.conf:ro", strings.Replace(req.Template, "@", ":", 1)).Run()
}

func removeVolume(id string) error {
	base := filepath.Join(volumeRoot, id)
	mnt := filepath.Join(base, "mnt")
	var parent, dir unix.Stat_t
	if err := unix.Stat(volumeRoot, &parent); err != nil {
		return err
	}
	if err := unix.Stat(mnt, &dir); err == nil {
		if dir.Dev != parent.Dev {
			if err := exec.Command("sudo", "-n", volumeHelper, "umount", id).Run(); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	policy := filepath.Join(base, "policy.json")
	for _, path := range []string{mnt, policy, policy + ".tmp", base, base + ".img"} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return os.RemoveAll(filepath.Join(socketRoot, id))
}

func (b *linuxSandbox) remove() error {
	if b.proxy != nil {
		_ = b.proxy.Close()
		b.proxy = nil
	}
	name := containerPrefix + b.ID
	if err := exec.Command("docker", "rm", "-f", name).Run(); err != nil {
		out, listErr := exec.Command("docker", "ps", "-aq", "--filter", "name=^/"+name+"$").Output()
		if listErr != nil || len(out) != 0 {
			return err
		}
	}
	return removeVolume(b.ID)
}

func (m *sandboxSupervisor) destroy(b *linuxSandbox) error {
	if err := b.remove(); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.boxes, b.ID)
	m.mu.Unlock()
	err := b.lock.Release()
	b.lock = nil
	return err
}

func (m *sandboxSupervisor) create(w http.ResponseWriter, r *http.Request) {
	var req sandbox.Create
	if json.NewDecoder(r.Body).Decode(&req) != nil || !sandbox.ID.MatchString(req.ID) || !workerID.MatchString(req.WorkerID) ||
		req.LeaseID == "" || req.SlotIndex < 1 || req.Host != m.agent.cfg.Host || !sandbox.Template.MatchString(req.Template) || req.CPU <= 0 || req.Memory <= 0 || req.DiskGB <= 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	b := &linuxSandbox{SandboxReport: req.SandboxReport}
	b.mu.Lock()
	defer b.mu.Unlock()
	m.mu.Lock()
	if !m.ready || req.BootID != m.boot || m.boxes[b.ID] != nil {
		m.mu.Unlock()
		w.WriteHeader(http.StatusConflict)
		return
	}
	if err := m.claim(b); err != nil {
		m.mu.Unlock()
		w.WriteHeader(http.StatusConflict)
		return
	}
	m.boxes[b.ID] = b
	m.mu.Unlock()
	err := errors.Join(b.launch(req), r.Context().Err())
	status := http.StatusServiceUnavailable
	if err != nil {
		if cleanup := m.destroy(b); cleanup != nil {
			err, status = errors.Join(err, cleanup), http.StatusInternalServerError
		}
	}
	m.mu.Lock()
	b.settled = true
	m.mu.Unlock()
	if err != nil {
		m.agent.log.Error("sandbox launch failed", "id", b.ID, "err", err)
		w.WriteHeader(status)
		return
	}
	b.status(w, "running")
}

func (b *linuxSandbox) status(w http.ResponseWriter, state string) {
	out := map[string]any{"id": b.ID, "status": state, "network": b.policy}
	if len(b.policy.Allow) > 0 {
		out["proxy"] = "http://127.0.0.1:3128"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (m *sandboxSupervisor) handle(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	b := m.boxes[r.PathValue("id")]
	adopted := m.adopted
	m.mu.Unlock()
	preview := strings.HasSuffix(r.Pattern, "/proxy/{rest...}")
	if b == nil {
		if !adopted {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !preview && r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if preview {
		b.preview(w, r)
		return
	}
	if r.Method == http.MethodPost {
		b.exec(w, r)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.Method == http.MethodDelete {
		if b.lock != nil {
			if err := m.destroy(b); err != nil {
				m.agent.log.Error("sandbox cleanup failed", "id", b.ID, "err", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	if b.proxy == nil || b.lock == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method == http.MethodPatch {
		var body struct {
			Network *sandbox.Policy `json:"network"`
		}
		dec := json.NewDecoder(r.Body)
		if dec.Decode(&body) != nil || body.Network == nil || dec.Decode(new(any)) != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := b.setPolicy(*body.Network); err != nil {
			m.agent.log.Error("sandbox network change failed", "id", b.ID, "err", errors.Join(err, m.destroy(b)))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
	}
	state := "running"
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		out, err := exec.CommandContext(r.Context(), "docker", "inspect", "--format", "{{.State.Status}}", containerPrefix+b.ID).Output()
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		state = strings.TrimSpace(string(out))
	}
	b.status(w, state)
}

type cappedBuffer struct{ buf bytes.Buffer }

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.buf.Write(p[:min(len(p), maxExecOutput-c.buf.Len())])
	return len(p), nil
}

func (b *linuxSandbox) exec(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})
	var body struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxExecBody)).Decode(&body); err != nil || body.Command == "" {
		status := http.StatusBadRequest
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			status = http.StatusRequestEntityTooLarge
		}
		w.WriteHeader(status)
		return
	}
	var stdout, stderr cappedBuffer
	cmd := exec.CommandContext(r.Context(), "docker", "exec", containerPrefix+b.ID, "sh", "-c", body.Command)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil && cmd.ProcessState == nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"exit_code": cmd.ProcessState.ExitCode(), "stdout": stdout.buf.String(), "stderr": stderr.buf.String()})
}

func (b *linuxSandbox) preview(w http.ResponseWriter, r *http.Request) {
	_, path, _ := strings.Cut(r.URL.EscapedPath(), "/proxy/")
	target, err := url.Parse("http://runner/" + path)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	target.RawQuery = r.URL.RawQuery
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		fd, err := unix.Open(filepath.Join(volumeRoot, b.ID, "mnt/tmp/runner.sock"), unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		defer func() { _ = unix.Close(fd) }()
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK {
			return nil, errors.New("invalid runner socket")
		}
		return (&net.Dialer{}).DialContext(ctx, "unix", fmt.Sprintf("/proc/self/fd/%d", fd))
	}}
	proxy := httputil.ReverseProxy{Transport: transport, FlushInterval: -1, Rewrite: func(pr *httputil.ProxyRequest) {
		pr.Out.URL = target
		pr.Out.Header.Del("Authorization")
		pr.Out.Header.Del("X-Agent37-Key")
	}}
	proxy.ServeHTTP(w, r)
}
