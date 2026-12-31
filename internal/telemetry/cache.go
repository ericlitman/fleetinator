package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
)

const (
	StaleAfter  = 20 * time.Second
	SilentAfter = 60 * time.Second

	ShhwitchPollInterval = 5 * time.Second
)

type cachedEntry struct {
	report     HostReport
	receivedAt time.Time
}

type Cache struct {
	mu       sync.RWMutex
	reports  map[string]cachedEntry
	shhwitch ShhwitchSnapshot
	now      func() time.Time
}

func NewCache(now func() time.Time) *Cache {
	if now == nil {
		now = time.Now
	}
	return &Cache{
		reports: make(map[string]cachedEntry),
		now:     now,
	}
}

// Put caches the report unless a fresh cached report from another boot was sampled later.
func (c *Cache) Put(report HostReport) (accepted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.reports[report.Host]; ok &&
		report.BootID != cached.report.BootID &&
		report.SampledAt.Before(cached.report.SampledAt) &&
		c.now().Sub(cached.receivedAt) <= StaleAfter {
		return false
	}
	c.reports[report.Host] = cachedEntry{
		report:     report,
		receivedAt: c.now(),
	}
	return true
}

func (c *Cache) Get(host string) (CachedReport, Freshness) {
	c.mu.RLock()
	rec, ok := c.reports[host]
	c.mu.RUnlock()
	if !ok {
		return CachedReport{}, FreshnessMissing
	}
	return CachedReport{
		Report:     rec.report,
		ReceivedAt: rec.receivedAt.UTC(),
	}, ClassifyFreshness(c.now().Sub(rec.receivedAt))
}

func ClassifyFreshness(age time.Duration) Freshness {
	switch {
	case age > SilentAfter:
		return FreshnessSilent
	case age > StaleAfter:
		return FreshnessStale
	default:
		return FreshnessFresh
	}
}

func (c *Cache) SetShhwitch(snap ShhwitchSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shhwitch = snap
}

func (c *Cache) Shhwitch() ShhwitchSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.shhwitch
}

func (c *Cache) PollShhwitchOnce(ctx context.Context, client *http.Client, healthURL string) ShhwitchSnapshot {
	snap := ShhwitchSnapshot{PolledAt: c.now().UTC()}
	u, err := url.Parse(healthURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		snap.Error = "shhwitch URL must use http or https with a hostname and no embedded credentials"
		c.SetShhwitch(snap)
		return snap
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
	if err != nil {
		snap.Error = auth.SanitizeError(err)
		c.SetShhwitch(snap)
		return snap
	}
	resp, err := client.Do(req)
	if err != nil {
		snap.Error = auth.SanitizeError(err)
		c.SetShhwitch(snap)
		return snap
	}
	defer func() { _ = resp.Body.Close() }()

	// shhwitch intentionally returns HTTP 503 with the full JSON payload when any host is degraded.
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable {
		snap.Error = fmt.Sprintf("unexpected status %d", resp.StatusCode)
		c.SetShhwitch(snap)
		return snap
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		snap.Error = auth.SanitizeError(err)
		c.SetShhwitch(snap)
		return snap
	}
	var payload struct {
		Hosts map[string]ShhwitchHostHealth `json:"hosts"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		snap.Error = fmt.Errorf("decode shhwitch health: %w", err).Error()
		c.SetShhwitch(snap)
		return snap
	}
	snap.Reachable = true
	snap.Hosts = payload.Hosts
	c.SetShhwitch(snap)
	return snap
}

func (c *Cache) StartShhwitchPoller(ctx context.Context, client *http.Client, healthURL string) {
	if client == nil {
		client = &http.Client{
			Timeout:       4 * time.Second,
			CheckRedirect: auth.DisallowRedirects,
		}
	}
	go func() {
		c.PollShhwitchOnce(ctx, client, healthURL)
		ticker := time.NewTicker(ShhwitchPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c.PollShhwitchOnce(ctx, client, healthURL)
			}
		}
	}()
}
