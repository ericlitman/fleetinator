//go:build unix

package telemetry

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type Collector struct {
	Host          string
	HomeDir       string
	ExtraDisks    []string
	T3URL         string
	WorkersSource func() []WorkerHeartbeat
	mu            sync.Mutex
	prevCPU       cpuSample
	hasPrevCPU    bool
}

type cpuSample struct {
	idle  uint64
	total uint64
}

func (c *Collector) Collect(ctx context.Context) HostReport {
	home := c.HomeDir
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	rep := HostReport{
		Host:      c.Host,
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		SampledAt: time.Now().UTC(),
		CPUCores:  runtime.NumCPU(),
		Pressure: Pressure{
			CPU:    PressureUnknown,
			Memory: PressureUnknown,
			IO:     PressureUnknown,
			Disk:   PressureUnknown,
		},
	}

	var (
		wg      sync.WaitGroup
		disks   []DiskVolume
		holders []HeavySlotHolder
		t3      T3Status
		docker  DockerStatus
		simlock *SimlockStatus
		shm     *ShmStatus
	)

	wg.Add(5)
	go func() {
		defer wg.Done()
		c.collectOS(ctx, &rep)
	}()
	go func() {
		defer wg.Done()
		disks = collectDisks(home, c.ExtraDisks)
	}()
	go func() {
		defer wg.Done()
		holders, _ = ProbeHeavySlots(filepath.Join(home, ".cache", "heavy-run-turn"))
	}()
	go func() {
		defer wg.Done()
		t3 = collectT3(ctx, home, c.T3URL)
	}()
	go func() {
		defer wg.Done()
		docker = collectDocker(ctx)
	}()
	if runtime.GOOS == "darwin" {
		wg.Add(2)
		go func() {
			defer wg.Done()
			simlock = collectSimlock(ctx)
		}()
		go func() {
			defer wg.Done()
			shm = collectShm(ctx)
		}()
	}
	wg.Wait()

	rep.Disks = disks
	if len(rep.Disks) > 0 {
		rep.Pressure.Disk = PressureNormal
		for _, d := range rep.Disks {
			if d.FreeGB < 40 {
				rep.Pressure.Disk = PressureSevere
			} else if d.FreeGB < 80 && rep.Pressure.Disk == PressureNormal {
				rep.Pressure.Disk = PressureElevated
			}
		}
	}
	rep.HeavySlotHolders = holders
	rep.T3 = t3
	rep.Docker = docker
	rep.Simlock = simlock
	rep.Shm = shm
	if c.WorkersSource != nil {
		rep.Workers = c.WorkersSource()
	}
	return rep
}

func collectDisks(home string, extra []string) []DiskVolume {
	candidates := []string{home}
	if _, err := os.Stat("/Volumes/CI"); err == nil {
		candidates = append(candidates, "/Volumes/CI")
	}
	candidates = append(candidates, extra...)
	seen := make(map[string]bool, len(candidates))
	var vols []DiskVolume
	for _, p := range candidates {
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		var st unix.Statfs_t
		if err := unix.Statfs(p, &st); err != nil {
			continue
		}
		bsize := float64(st.Bsize)
		freeGB := (float64(st.Bavail) * bsize) / (1024 * 1024 * 1024)
		totalGB := (float64(st.Blocks) * bsize) / (1024 * 1024 * 1024)
		vols = append(vols, DiskVolume{
			Path:    p,
			FreeGB:  freeGB,
			TotalGB: totalGB,
		})
	}
	return vols
}

func collectT3(ctx context.Context, home, t3URL string) T3Status {
	var status T3Status
	envData, err := os.ReadFile(filepath.Join(home, ".t3", "userdata", "environment-id"))
	if err == nil {
		status.EnvironmentID = strings.TrimSpace(string(envData))
	}
	if t3URL == "" {
		t3URL = "http://127.0.0.1:3773"
	}
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(t3URL, "/")+"/", nil)
	if err == nil {
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode < 500 {
				status.Reachable = true
			}
		}
	}
	projectsDir := filepath.Join(home, "projects")
	if entries, err := os.ReadDir(projectsDir); err == nil {
		projects := make(map[string]string)
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			p := filepath.Join(projectsDir, entry.Name())
			if _, err := os.Stat(filepath.Join(p, ".git")); err == nil {
				projects[entry.Name()] = p
			}
		}
		if len(projects) > 0 {
			status.Projects = projects
		}
	}
	return status
}

func collectDocker(ctx context.Context) DockerStatus {
	bin, err := exec.LookPath("docker")
	if err != nil {
		return DockerStatus{}
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, bin, "info", "--format", "{{json .Runtimes}}").Output()
	if err != nil {
		return DockerStatus{}
	}
	var runtimes map[string]any
	if err := json.Unmarshal(out, &runtimes); err != nil {
		return DockerStatus{Reachable: true}
	}
	names := make([]string, 0, len(runtimes))
	hasRunsc := false
	for k := range runtimes {
		names = append(names, k)
		if k == "runsc" || k == "runsc-none" {
			hasRunsc = true
		}
	}
	slices.Sort(names)
	return DockerStatus{
		Reachable: true,
		Runtimes:  names,
		HasRunsc:  hasRunsc,
	}
}

var (
	simlockRunningRe = regexp.MustCompile(`Running global:\s+(\d+)\s+\+\s+(\d+)\s+reserved/(\d+)`)
	simlockQueueRe   = regexp.MustCompile(`Queue depth:\s+(\d+)`)
)

func collectSimlock(ctx context.Context) *SimlockStatus {
	bin, err := exec.LookPath("simlock")
	if err != nil {
		return nil
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, bin, "status").CombinedOutput()
	if err != nil {
		return &SimlockStatus{Running: false}
	}
	text := string(out)
	st := &SimlockStatus{Running: strings.Contains(text, "Daemon: running")}
	if m := simlockRunningRe.FindStringSubmatch(text); len(m) == 4 {
		st.Booted, _ = strconv.Atoi(m[1])
		st.Reserved, _ = strconv.Atoi(m[2])
		st.MaxRunning, _ = strconv.Atoi(m[3])
	}
	if m := simlockQueueRe.FindStringSubmatch(text); len(m) == 2 {
		st.QueueDepth, _ = strconv.Atoi(m[1])
	}
	return st
}

func collectShm(ctx context.Context) *ShmStatus {
	bin, err := exec.LookPath("shmtool")
	if err != nil {
		return nil
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, bin, "stat", "apple.sim.cfprefs.user.daemonv").CombinedOutput()
	if err != nil {
		return &ShmStatus{Present: false}
	}
	text := strings.TrimSpace(string(out))
	st := &ShmStatus{Present: true}
	for _, field := range strings.Fields(text) {
		if k, v, ok := strings.Cut(field, "="); ok {
			switch k {
			case "uid", "owner":
				st.Owner = v
			case "mode":
				st.Mode = v
			}
		}
	}
	if st.Owner == "" {
		st.Owner = text
	}
	return st
}
