package scaleset

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	gh "github.com/actions/scaleset"
	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type Manager struct {
	reaped    func(host, kind, id string)
	config    config
	github    *gh.Client
	db        *store.Store
	fleet     store.Fleet
	agingRate float64
	log       *slog.Logger
	agents    map[string]agentClient
	sets      []*scaleSet
	cursor    int
	wake      chan struct{}
	results   chan pollResult
}

type slot struct {
	host  string
	index int
}

type scaleSet struct {
	deafSince                              time.Time
	scale                                  Scale
	snapshot                               atomic.Pointer[Snapshot]
	cfg                                    setConfig
	id                                     int
	session                                *gh.MessageSessionClient
	stats                                  *gh.RunnerScaleSetStatistic
	hints                                  chan struct{}
	hint                                   bool
	backing                                []slot
	lastID, polling, outstanding, capacity int
	cancel                                 context.CancelFunc
}

type pollResult struct {
	set      *scaleSet
	id       int
	session  *gh.MessageSessionClient
	begin    time.Time
	msg      *gh.RunnerScaleSetMessage
	err      error
	canceled bool
}

func (m *Manager) Wake() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func githubError(err error) string {
	if e, ok := errors.AsType[*gh.RequestResponseError](err); ok && e.Response != nil {
		code := e.Response.StatusCode
		if code >= 200 && code < 300 {
			err = fmt.Errorf("invalid response (HTTP %d)", code)
		} else {
			err = fmt.Errorf("HTTP %d %s", code, http.StatusText(code))
		}
	} else if e, ok := errors.AsType[*url.Error](err); ok {
		err = e.Err
	}
	return auth.SanitizeError(err)
}

func (m *Manager) closeSession(ctx context.Context, s *scaleSet) {
	if err := s.session.Close(ctx); err != nil {
		m.log.Warn("session close failed", "set", s.cfg.Name, "err", githubError(err))
	}
	s.session, s.stats, s.lastID = nil, nil, 0
	s.outstanding, s.capacity = 0, 0
}

func (m *Manager) Run(ctx context.Context) {
	defer func() {
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		for _, s := range m.sets {
			if s.session != nil {
				m.closeSession(shutdown, s)
			}
		}
	}()
	m.Wake()
	for {
		var wake bool
		var received *scaleSet
		var id int
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
			wake = true
		case result := <-m.results:
			s := result.set
			s.cancel()
			s.cancel = nil
			if s.session == nil {
				if result.err != nil {
					m.log.Warn("scale set open failed", "set", s.cfg.Name, "err", result.err)
					continue
				}
				s.id, s.session = result.id, result.session
				s.stats = s.session.Session().Statistics
				break
			}
			if result.err != nil && !result.canceled {
				m.log.Warn("message poll failed", "set", s.cfg.Name, "err", githubError(result.err))
				closeCtx, done := context.WithTimeout(ctx, 5*time.Second)
				m.closeSession(closeCtx, s)
				done()
				continue
			}
			refreshed, err := m.receive(ctx, result)
			if err != nil {
				m.log.Warn("cannot process scale set observation", "set", s.cfg.Name, "err", err)
				continue
			}
			s.finishPoll(refreshed)
			if result.msg != nil || !result.canceled {
				s.outstanding = s.polling
			}
			if result.msg != nil {
				received, id = s, result.msg.MessageID
			}
		}
		if err := m.reconcile(ctx); err != nil {
			if ctx.Err() == nil {
				m.log.Warn("CI reconciliation failed", "err", err)
			}
			continue
		}
		if received != nil {
			ack, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := received.session.DeleteMessage(ack, id); err == nil {
				received.lastID = id
			} else {
				m.log.Warn("message acknowledgment failed", "set", received.cfg.Name, "message", id, "err", githubError(err))
				m.closeSession(ack, received)
			}
			done()
		}
		m.poll(ctx, wake)
	}
}

func (m *Manager) receive(ctx context.Context, result pollResult) (refreshed bool, err error) {
	s, msg := result.set, result.msg
	if msg == nil {
		if result.canceled {
			waiting, err := m.db.HasUnackedExits(ctx, s.id, result.begin)
			if err != nil || !waiting {
				return false, err
			}
		}
		set, err := m.github.GetRunnerScaleSetByID(ctx, s.id)
		if err != nil {
			return false, fmt.Errorf("cannot refresh scale set statistics: %s", githubError(err))
		}
		if set == nil || set.Statistics == nil {
			return false, errors.New("scale set statistics missing")
		}
		s.stats = set.Statistics
		if !result.canceled && s.polling > 0 {
			s.hint = false
			m.cursor = (slices.Index(m.sets, s) + 1) % len(m.sets)
		}
		return true, m.db.AckExits(ctx, s.id, result.begin)
	}
	record := func(id int, name string, base gh.JobMessageBase, completed bool) error {
		job := store.CIJob{WorkflowRunID: base.WorkflowRunID, Repository: base.OwnerName + "/" + base.RepositoryName, JobID: base.JobID, JobDisplayName: base.JobDisplayName, EventName: base.EventName}
		return m.db.RecordCIJob(ctx, s.id, id, name, job, completed, time.Now())
	}
	for _, start := range msg.JobStartedMessages {
		if err := record(start.RunnerID, start.RunnerName, start.JobMessageBase, false); err != nil {
			return false, err
		}
	}
	for _, end := range msg.JobCompletedMessages {
		if err := record(end.RunnerID, end.RunnerName, end.JobMessageBase, true); err != nil {
			return false, err
		}
	}
	s.stats = msg.Statistics
	return true, nil
}

func (m *Manager) poll(ctx context.Context, wake bool) {
	for _, s := range m.sets {
		if s.cancel != nil {
			if s.session != nil && s.polling != s.capacity {
				s.cancel()
			}
			continue
		}
		if s.session == nil && !wake {
			continue
		}
		poll, cancel := context.WithCancel(ctx)
		s.cancel = cancel
		s.polling = max(0, s.capacity)
		s.outstanding = max(s.outstanding, s.polling)
		session, last, capacity := s.session, s.lastID, s.polling
		begin := time.Now()
		if s.deafSince.IsZero() {
			s.deafSince = begin
			s.publish()
		}
		go func() {
			result := pollResult{set: s, begin: begin}
			if session == nil {
				result.id, result.session, result.err = m.open(poll, s.cfg)
			} else {
				result.msg, result.err = session.GetMessage(poll, last, capacity)
				result.canceled = poll.Err() != nil
			}
			m.results <- result
		}()
	}
}

func (s *scaleSet) owns(r store.CIRunner) bool {
	return s.session != nil && r.ScaleSetID == s.id && strings.EqualFold(r.ScaleSetName, s.cfg.Name)
}

func (m *Manager) inventory(rows []store.CIRunner) ([][]store.CIRunner, []demand) {
	bySet := make([][]store.CIRunner, len(m.sets))
	demands := make([]demand, len(m.sets))
	for i, s := range m.sets {
		if s.session == nil {
			demands[i] = demand{unknown: true, unopened: true}
			for _, r := range rows {
				if r.State == "running" && strings.EqualFold(r.ScaleSetName, s.cfg.Name) {
					demands[i].running++
				}
			}
			continue
		}
		for _, r := range rows {
			if s.owns(r) {
				bySet[i] = append(bySet[i], r)
			}
		}
		assigned := 0
		if s.stats != nil {
			assigned = max(0, s.stats.TotalAssignedJobs)
		}
		demands[i] = summarize(bySet[i], assigned, s.hint)
		demands[i].unknown = s.stats == nil
	}
	return bySet, demands
}

func (m *Manager) reconcile(ctx context.Context) error {
	for _, s := range m.sets {
		select {
		case <-s.hints:
			s.hint = true
		default:
		}
	}
	if err := m.db.WithdrawCI(ctx, func(r store.CIRunner) bool {
		return slices.ContainsFunc(m.sets, func(s *scaleSet) bool {
			return s.owns(r) || r.State == "issuing" && s.session == nil && strings.EqualFold(r.ScaleSetName, s.cfg.Name)
		})
	}, time.Now()); err != nil {
		return err
	}
	current, err := m.db.CIRunners(ctx)
	if err != nil {
		return err
	}
	rows, demands := m.inventory(current)
	for i := range m.sets {
		d := demands[i]
		p := PlanReconcile(d)
		for _, r := range rows[i] {
			switch r.State {
			case "pending":
				if p.cancel > 0 {
					if err := m.db.CancelPendingReservation(ctx, r.ReservationID, time.Now()); err != nil {
						return err
					}
					p.cancel--
				}
			case "issuing", "starting", "reaping", "exited", "retired":
				reap := p.reap > 0 && r.WorkerState == store.WorkerStarting
				if err := m.recover(ctx, r, reap); err != nil {
					m.log.Warn("CI worker retained", "worker", r.WorkerID, "err", err)
				}
			}
		}
	}
	return m.offer(ctx, time.Now())
}

func (m *Manager) offer(ctx context.Context, now time.Time) error {
	var chosen [][]slot
	withdrawing := make(map[string]bool)
	current, err := m.db.OfferCI(ctx, now, m.fleet, func(current []store.CIRunner, hosts []scorer.Host, pending []allocator.Request) store.CIPlan {
		rows, demands := m.inventory(current)
		var p store.CIPlan
		var target []int
		p, target, chosen = m.budget(hosts, rows, demands, pending, now)
		held := make(map[string]bool)
		for i, s := range m.sets {
			d := demands[i]
			if s.outstanding > min(d.live, d.assigned)+target[i] {
				for _, r := range p.Withdraw {
					if s.owns(r) {
						held[r.Host] = true
					}
				}
			}
		}
		for lease, r := range p.Withdraw {
			if held[r.Host] {
				withdrawing[lease] = true
				delete(p.Withdraw, lease)
			}
		}
		if len(held) == 0 {
			return p
		}
		blocked := func(req scorer.ResourceVector, d scorer.Decision) bool {
			if !held[d.Host] {
				return false
			}
			i := slices.IndexFunc(hosts, func(h scorer.Host) bool { return h.Config.Host == d.Host })
			h := &hosts[i]
			if slotTaken(h, req.SlotKind, d.SlotIndex) || scorer.Pick(req, hosts[i:i+1]).Outcome != scorer.OutcomePlaced {
				return true
			}
			allocator.Allocate(h, req, d.SlotIndex, now)
			return false
		}
		p.Queue = slices.DeleteFunc(p.Queue, func(q allocator.Placement) bool { return blocked(q.Request.Resources, q.Decision) })
		p.Offers = slices.DeleteFunc(p.Offers, func(r store.CIRequest) bool { return blocked(r.Resources, r.Decision) })
		return p
	})
	if err != nil {
		return err
	}
	rows, demands := m.inventory(current)
	retiring := m.retiringSlots(rows, demands)
	start := m.cursor
	for j := range m.sets {
		i := (start + j) % len(m.sets)
		s, d := m.sets[i], demands[i]
		for _, r := range rows[i] {
			if withdrawing[r.LeaseID] {
				d.offered--
			}
		}
		s.capacity = min(d.live, d.assigned) + d.offered
		for _, key := range s.backing {
			if owner := retiring[key]; owner != nil && owner != s && s.capacity > s.outstanding {
				s.capacity--
			}
		}
		s.scale = Scale{Desired: d.assigned, Running: d.running, Offered: d.offered, Capacity: s.capacity}
		s.publish()
		p := PlanReconcile(d)
		prioritizeOffers(rows[i], chosen[i])
		for _, r := range rows[i] {
			if r.State == "offered" && !withdrawing[r.LeaseID] && p.spawn > 0 {
				m.cursor = (i + 1) % len(m.sets)
				if err := m.launch(ctx, r); err != nil {
					m.log.Warn("CI launch unresolved", "worker", r.WorkerID, "err", err)
				}
				p.spawn--
			}
		}
	}
	return nil
}

func prioritizeOffers(rows []store.CIRunner, chosen []slot) {
	for _, key := range chosen {
		for j, r := range rows {
			if r.State == "offered" && r.Host == key.host && r.SlotIndex == key.index {
				rows[0], rows[j] = rows[j], rows[0]
				rows = rows[1:]
				break
			}
		}
	}
}

func (m *Manager) retiringSlots(rows [][]store.CIRunner, demands []demand) map[slot]*scaleSet {
	retiring := make(map[slot]*scaleSet)
	for i, s := range m.sets {
		d := demands[i]
		if s.outstanding > d.live+d.offered {
			for _, key := range s.backing {
				retiring[key] = s
			}
			continue
		}
		s.backing = s.backing[:0]
		for _, r := range rows[i] {
			switch r.State {
			case "offered", "issuing", "starting", "running":
				s.backing = append(s.backing, slot{r.Host, r.SlotIndex})
			}
		}
	}
	return retiring
}

func (m *Manager) launch(ctx context.Context, r store.CIRunner) error {
	if err := m.db.TransitionCI(ctx, r, "issuing", time.Now()); err != nil {
		return err
	}
	r.State = "issuing"
	jit, err := m.github.GenerateJitRunnerConfig(ctx, &gh.RunnerScaleSetJitRunnerSetting{Name: r.RunnerName, WorkFolder: "_work"}, r.ScaleSetID)
	if err != nil {
		return fmt.Errorf("JIT registration failed: %s", githubError(err))
	}
	if jit.Runner == nil || jit.Runner.ID <= 0 || jit.EncodedJITConfig == "" || jit.Runner.Name != r.RunnerName || (jit.Runner.RunnerScaleSetID != 0 && jit.Runner.RunnerScaleSetID != r.ScaleSetID) {
		return errors.New("missing JIT configuration or mismatched runner identity")
	}
	r.GitHubRunnerID = jit.Runner.ID
	if err := m.db.TransitionCI(ctx, r, "starting", time.Now()); err != nil {
		return err
	}
	r.State = "starting"
	status, err := m.agents[r.Host].call(ctx, "spawn", telemetry.WorkerReport{WorkerIdentity: r.WorkerIdentity}, jit.EncodedJITConfig)
	if err != nil {
		return err
	}
	m.log.Info("CI runner submitted", "runner", r.RunnerName, "worker", r.WorkerID, "state", status.State)
	if status.State == "running" {
		return m.db.MarkWorkerRunning(ctx, r, time.Now())
	}
	return nil
}

func (m *Manager) recover(ctx context.Context, r store.CIRunner, reap bool) error {
	if r.GitHubRunnerID == 0 {
		ref, err := m.github.GetRunnerByName(ctx, r.RunnerName)
		if err != nil {
			return fmt.Errorf("cannot resolve JIT registration: %s", githubError(err))
		}
		if ref != nil {
			if ref.RunnerScaleSetID != r.ScaleSetID || ref.Name != r.RunnerName || ref.ID <= 0 {
				return errors.New("JIT identity mismatch")
			}
			r.GitHubRunnerID = ref.ID
		}
	}
	if r.State == "exited" || r.State == "retired" {
		if r.WorkerState == store.WorkerForceReleased && !slices.ContainsFunc(m.fleet(), func(h scorer.Host) bool {
			return h.Config.Host == r.Host && h.Freshness == telemetry.FreshnessFresh && h.Report != nil && h.Report.BootID != "" && h.Report.BootID != r.BootID
		}) {
			w, err := m.agents[r.Host].call(ctx, "fence", telemetry.WorkerReport{WorkerIdentity: r.WorkerIdentity}, "")
			if err != nil {
				return err
			}
			if w.State != "exited" && w.State != "absent" {
				return errors.New("force-released worker exit unconfirmed")
			}
		}
		if err := m.remove(ctx, r); err != nil && !errors.Is(err, gh.RunnerNotFoundError) {
			return err
		}
		next := "exitedPendingAck"
		if r.State == "retired" {
			next = "done"
		}
		return m.db.TransitionCI(ctx, r, next, time.Now())
	}
	agent := m.agents[r.Host]
	w, err := agent.call(ctx, "fence", telemetry.WorkerReport{WorkerIdentity: r.WorkerIdentity}, "")
	if err != nil {
		return err
	}
	if w.State == "absent" {
		if err := m.remove(ctx, r); err != nil && !errors.Is(err, gh.RunnerNotFoundError) {
			return err
		}
		if err := m.db.ReleaseCI(ctx, r, "agent fenced absent worker", time.Now()); err != nil {
			return err
		}
		m.reaped(r.Host, r.ScaleSetName, r.WorkerID)
		return nil
	}
	if w.State == "running" {
		return m.db.MarkWorkerRunning(ctx, r, time.Now())
	}
	if w.State != "idle" || w.InvocationID == "" || (!reap && r.State != "reaping") {
		return nil
	}
	w, err = agent.call(ctx, "inspect", w, "")
	if err != nil {
		return err
	}
	if w.State == "running" {
		return m.db.MarkWorkerRunning(ctx, r, time.Now())
	}
	if w.State != "idle" {
		return nil
	}
	if err := m.db.CheckReap(ctx, r); err != nil {
		return err
	}
	if r.State != "reaping" {
		if err := m.remove(ctx, r); err != nil && !errors.Is(err, gh.RunnerNotFoundError) {
			return err
		}
		if err := m.db.TransitionCI(ctx, r, "reaping", time.Now()); err != nil {
			return err
		}
	}
	if _, err = agent.call(ctx, "reap", w, ""); err != nil {
		return err
	}
	m.reaped(r.Host, r.ScaleSetName, r.WorkerID)
	return nil
}

func (m *Manager) remove(ctx context.Context, r store.CIRunner) error {
	if r.GitHubRunnerID == 0 {
		return nil
	}
	err := m.github.RemoveRunner(ctx, int64(r.GitHubRunnerID))
	switch {
	case errors.Is(err, gh.JobStillRunningError):
		if r.State == "starting" {
			if err := m.db.MarkWorkerRunning(ctx, r, time.Now()); err != nil {
				return err
			}
		}
		return gh.JobStillRunningError
	case errors.Is(err, gh.RunnerNotFoundError):
		return gh.RunnerNotFoundError
	case err != nil:
		return fmt.Errorf("GitHub runner removal failed: %s", githubError(err))
	}
	m.log.Info("GitHub runner removed", "worker", r.WorkerID, "runner", r.RunnerName)
	return nil
}
