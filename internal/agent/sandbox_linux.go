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
	"os"
	"os/exec"
	"path/filepath"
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
	volumeRoot      = "/home/fleetinator-sandboxes"
	socketRoot      = "/run/fleetinator-unfret"
	containerPrefix = "fleetinator-unfret-"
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
	mu     sync.Mutex
	lock   *SlotLock
	proxy  *sandbox.Proxy
	policy sandbox.Policy
}

func (a *Agent) sandboxRoutes(ctx context.Context, mux *http.ServeMux) {
	m := &sandboxSupervisor{agent: a, boxes: make(map[string]*linuxSandbox)}
	a.sandboxes = func(rep *telemetry.HostReport) {
		m.mu.Lock()
		defer m.mu.Unlock()
		rep.RunscReady, rep.RunscError = m.ready, m.failure
		for _, b := range m.boxes {
			rep.Sandboxes = append(rep.Sandboxes, b.SandboxReport)
		}
	}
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

func (m *sandboxSupervisor) start(ctx context.Context) {
	for ctx.Err() == nil {
		var err error
		if !m.adopted {
			err = m.adopt(ctx)
			m.mu.Lock()
			m.adopted = err == nil
			m.mu.Unlock()
		}
		if err == nil {
			if e := exec.CommandContext(ctx, "docker", "run", "--rm", "--pull=never", "--runtime=runsc-unfret", "--network=none", "alpine:latest", "/bin/true").Run(); e != nil {
				err = fmt.Errorf("runsc-unfret canary: %w", e)
			}
		}
		m.mu.Lock()
		m.ready = err == nil
		m.failure = ""
		if err != nil {
			m.failure = err.Error()
		}
		m.mu.Unlock()
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(ReportInterval):
		}
	}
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
			if err := m.agent.confirmExit(ctx, b.WorkerID); err != nil {
				return err
			}
			continue
		}
		m.mu.Lock()
		exists := m.boxes[b.ID] != nil
		m.mu.Unlock()
		if exists {
			continue
		}
		if err := m.claim(b); err != nil {
			return err
		}
		if err := b.listen(); err != nil {
			_ = b.lock.Release()
			return err
		}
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
	if err := exec.Command("sudo", "-n", "mount", "-o", "loop,nodev,nosuid", img, mnt).Run(); err != nil {
		return fmt.Errorf("mount volume: %w", err)
	}
	if err := exec.Command("sudo", "-n", "install", "-d", "-m", "0755", mnt+"/unfret").Run(); err != nil {
		return err
	}
	if err := exec.Command("sudo", "-n", "install", "-d", "-m", "1777", mnt+"/tmp", mnt+"/var-tmp").Run(); err != nil {
		return err
	}
	if err := b.listen(); err != nil {
		return err
	}
	return exec.Command("docker", "run", "-d", "--pull=never", "--name", containerPrefix+b.ID,
		"--runtime=runsc-unfret", "--network=none", "--cgroup-parent=unfret-sandboxes.slice",
		fmt.Sprintf("--cpus=%g", req.CPU), fmt.Sprintf("--memory=%gg", req.Memory),
		"--label", "fleetinator.sandbox.id="+b.ID, "--label", "fleetinator.worker.id="+b.WorkerID,
		"--label", "fleetinator.lease.id="+b.LeaseID, "--label", "fleetinator.slot.index="+strconv.Itoa(b.SlotIndex),
		"--label", "fleetinator.boot.id="+b.BootID, "-e", "RUNNER_SOCKET=/run/unfret/runner.sock",
		"-v", mnt+"/unfret:/home/node/unfret", "-v", mnt+"/tmp:/tmp", "-v", mnt+"/var-tmp:/var/tmp",
		"-v", filepath.Join(socketRoot, b.ID)+":/run/unfret", strings.Replace(req.Template, "@", ":", 1)).Run()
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
			if err := exec.Command("sudo", "-n", "umount", mnt).Run(); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, path := range []string{mnt, base, base + ".img"} {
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
	if err := errors.Join(b.launch(req), r.Context().Err()); err != nil {
		m.agent.log.Error("sandbox launch failed", "id", b.ID, "err", errors.Join(err, m.destroy(b)))
		w.WriteHeader(http.StatusServiceUnavailable)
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
		if err := b.proxy.SetPolicy(*body.Network); err != nil {
			m.agent.log.Error("sandbox network change failed", "id", b.ID, "err", errors.Join(err, m.destroy(b)))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		b.policy = *body.Network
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

func (b *linuxSandbox) exec(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})
	var body struct {
		Command string `json:"command"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil || body.Command == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(r.Context(), "docker", "exec", containerPrefix+b.ID, "sh", "-c", body.Command)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil && cmd.ProcessState == nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"exit_code": cmd.ProcessState.ExitCode(), "stdout": stdout.String(), "stderr": stderr.String()})
}

func (b *linuxSandbox) preview(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		fd, err := unix.Open(filepath.Join(socketRoot, b.ID, "runner.sock"), unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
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
		pr.Out.URL.Scheme, pr.Out.URL.Host = "http", "runner"
		pr.Out.URL.Path = "/" + r.PathValue("rest")
		pr.Out.URL.RawPath = ""
		pr.Out.URL.RawQuery = r.URL.RawQuery
		pr.Out.Header.Del("Authorization")
		pr.Out.Header.Del("X-Agent37-Key")
	}}
	proxy.ServeHTTP(w, r)
}
