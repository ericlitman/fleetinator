//go:build unix

package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const testAgingRate = 0.1

var testNow = time.Unix(1_800_000_000, 0).UTC()

func ptr[T any](v T) *T { return &v }

func testFleet(bootID string) Fleet {
	return func() []scorer.Host {
		var hosts []scorer.Host
		for _, name := range []string{"linux-1", "linux-2"} {
			hosts = append(hosts, scorer.Host{
				Config: registry.HostConfig{
					Host: name, OS: "linux", AlwaysOn: true, Weight: 100, SingleCore: 1, MultiCore: 1,
					TotalCPUCores: 16, TotalMemGB: 64, CapacityUnits: 4, HeavyRunSlots: 4, CISlots: map[string]int{"ci-linux": 2},
				},
				Freshness: telemetry.FreshnessFresh,
				Report: &telemetry.HostReport{
					BootID: bootID, CPUUsedPercent: ptr(0.0), MemAvailRatio: ptr(1.0), MemAvailGB: ptr(64.0),
					Disks: []telemetry.DiskVolume{{Path: "/", FreeGB: 100}},
				},
			})
		}
		return hosts
	}
}

func reserve(t *testing.T, st *Store, req ReservationRequest) Reservation {
	t.Helper()
	res, _, err := tryReserve(st, req)
	if err != nil {
		t.Fatalf("Reserve %s: %v", req.IdempotencyKey, err)
	}
	return res
}

func tryReserve(st *Store, req ReservationRequest) (Reservation, bool, error) {
	if req.WorkloadKind == "" {
		req.WorkloadKind = "ci"
	}
	req.BasePriority = 3
	req, err := req.Normalize()
	if err != nil {
		return Reservation{}, false, err
	}
	return st.Reserve(context.Background(), req, func() time.Time { return testNow }, testFleet("boot-1"), testAgingRate)
}

func ciRequest(key string) ReservationRequest {
	return ReservationRequest{IdempotencyKey: key, ResourceVector: scorer.ResourceVector{SlotKind: "ci-linux", CPUCores: 1}}
}

func TestConcurrentReservationsNeverShareASlot(t *testing.T) {
	const slots, contenders = 4, 24
	st := openStore(t, filepath.Join(privateTempDir(t), "fleet.db"))

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		bySlot  = map[string]string{}
		created int
		queued  = map[string]bool{}
	)
	for i := range 2 * contenders {
		wg.Go(func() {
			res, isNew, err := tryReserve(st, ciRequest(fmt.Sprintf("job-%d", i/2)))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			if isNew {
				created++
			}
			if res.State == StatePending {
				queued[res.ID] = true
				return
			}
			slot := fmt.Sprintf("%s/%d", res.Host, res.SlotIndex)
			if holder, taken := bySlot[slot]; taken && holder != res.ID {
				t.Errorf("slot %s granted to %s and %s", slot, holder, res.ID)
			}
			bySlot[slot] = res.ID
		})
	}
	wg.Wait()
	if len(bySlot) != slots || created != contenders || len(queued) != contenders-slots {
		t.Fatalf("got %d slots, %d created, %d queued; want %d, %d, %d", len(bySlot), created, len(queued), slots, contenders, contenders-slots)
	}

	for _, table := range []string{"reservations", "workers"} {
		_, err := st.db.Exec(`UPDATE ` + table + ` SET host = 'linux-1', slot_index = 1`)
		if err == nil || !strings.Contains(err.Error(), "UNIQUE") {
			t.Errorf("expected the %s index to reject a double booking, got %v", table, err)
		}
	}
}

func TestIdempotentReplay(t *testing.T) {
	st := openStore(t, filepath.Join(privateTempDir(t), "fleet.db"))
	for name, tc := range map[string]struct {
		req   ReservationRequest
		state State
	}{
		"placed":           {ciRequest("placed"), StateGranted},
		"cloud overflow":   {ReservationRequest{IdempotencyKey: "cloud", ResourceVector: scorer.ResourceVector{CPUCores: 99, Overflow: "cloud"}}, StateOverflowed},
		"rejected":         {ReservationRequest{IdempotencyKey: "rejected", ResourceVector: scorer.ResourceVector{CPUCores: 99}}, StateFailed},
		"retained is gone": {ReservationRequest{IdempotencyKey: "gone", ResourceVector: scorer.ResourceVector{RetainedHost: "gone"}}, StateFailed},
	} {
		tc.req.RequiredCapabilities = []string{"linux", "linux"}
		first := reserve(t, st, tc.req)
		tc.req.RequiredCapabilities = []string{"linux"}
		tc.req.WorktreePath = ""
		again, created, err := tryReserve(st, tc.req)
		if err != nil || created || again != first || first.State != tc.state {
			t.Errorf("%s: replay = %+v created=%v err=%v, want %+v in state %s", name, again, created, err, first, tc.state)
		}
		tc.req.MemGB++
		if _, _, err := tryReserve(st, tc.req); !errors.Is(err, ErrConflict) {
			t.Errorf("%s: expected a conflict for a changed request, got %v", name, err)
		}
	}
	decisions, err := st.Decisions(context.Background(), DecisionFilter{})
	if err != nil || len(decisions) != 4 {
		t.Errorf("expected one decision per request, got %d err=%v", len(decisions), err)
	}
}

func TestPriorityIsBounded(t *testing.T) {
	for priority, ok := range map[int]bool{0: false, 1: true, 5: true, 6: false} {
		req := ciRequest("k")
		req.WorkloadKind, req.BasePriority = "ci", priority
		if _, err := req.Normalize(); (err == nil) != ok {
			t.Errorf("priority %d: expected ok=%v, got %v", priority, ok, err)
		}
	}
}

func TestSlotLifecycle(t *testing.T) {
	for _, tc := range []struct {
		slot            string
		lifecycle, want Lifecycle
	}{
		{"", "", LifecycleHeartbeat},
		{"", LifecycleHeartbeat, LifecycleHeartbeat},
		{"", LifecycleT3RunVerified, LifecycleT3RunVerified},
		{"", LifecycleWorkerBacked, ""},
		{"unfret-mac", "", LifecycleWorkerBacked},
		{"unfret-mac", LifecycleWorkerBacked, LifecycleWorkerBacked},
		{"unfret-mac", LifecycleHeartbeat, LifecycleHeartbeat},
		{"unfret-mac", LifecycleT3RunVerified, ""},
		{"ci-linux", LifecycleHeartbeat, ""},
		{"ci-macos", LifecycleHeartbeat, ""},
		{"unfret-linux", LifecycleHeartbeat, ""},
		{"ci-linux", "", LifecycleWorkerBacked},
	} {
		req := ReservationRequest{IdempotencyKey: "key", BasePriority: 1, Lifecycle: tc.lifecycle,
			ResourceVector: scorer.ResourceVector{WorkloadKind: "test", SlotKind: tc.slot}}
		got, err := req.Normalize()
		if (err != nil) != (tc.want == "") || err == nil && got.Lifecycle != tc.want {
			t.Errorf("slot %q lifecycle %q: got %q, %v, want %q", tc.slot, tc.lifecycle, got.Lifecycle, err, tc.want)
		}
	}
}

func TestNormalizeExcludeHosts(t *testing.T) {
	for _, tc := range []struct{ hosts, want []string }{
		{nil, nil},
		{[]string{}, nil},
		{[]string{"studio", "mini", "studio"}, []string{"mini", "studio"}},
	} {
		req := ReservationRequest{IdempotencyKey: "key", BasePriority: 1,
			ResourceVector: scorer.ResourceVector{WorkloadKind: "test", ExcludeHosts: tc.hosts}}
		got, err := req.Normalize()
		if err != nil || !slices.Equal(got.ExcludeHosts, tc.want) || (got.ExcludeHosts == nil) != (tc.want == nil) {
			t.Errorf("excludeHosts %#v: got %#v, %v, want %#v", tc.hosts, got.ExcludeHosts, err, tc.want)
		}
	}
}

func TestMacSlotVacant(t *testing.T) {
	type holders = []telemetry.SlotHolder
	for name, tc := range map[string]struct {
		sampled, received time.Duration
		freshness         telemetry.Freshness
		holders           holders
		slots             []int
		probeError        string
		want              bool
	}{
		"before expiry":                    {-time.Second, -time.Second, telemetry.FreshnessFresh, nil, nil, "", false},
		"at expiry":                        {0, 0, telemetry.FreshnessFresh, nil, nil, "", false},
		"vacant":                           {time.Second, time.Second, telemetry.FreshnessFresh, nil, nil, "", true},
		"agent clock ahead":                {time.Minute, -time.Second, telemetry.FreshnessFresh, nil, nil, "", false},
		"agent clock behind":               {-time.Minute, time.Second, telemetry.FreshnessFresh, nil, nil, "", true},
		"other holder":                     {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Label: "build"}}, []int{1}, "", true},
		"other lease":                      {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Label: "build", LeaseID: "other"}}, []int{1}, "", true},
		"review running":                   {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Label: "unfret-mac-worker"}}, []int{1}, "", false},
		"review lease under another label": {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Label: "build", LeaseID: "review"}}, []int{1}, "", false},
		"malformed holder":                 {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Malformed: true}}, []int{1}, "", false},
		"legacy holder without a label":    {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Legacy: true}}, []int{1}, "", false},
		"occupied slot without a holder":   {time.Second, time.Second, telemetry.FreshnessFresh, holders{{Slot: 1, Label: "build"}}, []int{1, 2}, "", false},
		"probe failed":                     {time.Second, time.Second, telemetry.FreshnessFresh, nil, nil, "probe failed", false},
		"stale":                            {time.Second, time.Second, telemetry.FreshnessStale, nil, nil, "", false},
	} {
		rec := telemetry.CachedReport{
			Report:     telemetry.HostReport{SampledAt: testNow.Add(tc.sampled), HeavySlotHolders: tc.holders, HeavySlots: tc.slots, HeavySlotError: tc.probeError},
			ReceivedAt: testNow.Add(tc.received),
		}
		if got := macSlotVacant(rec, tc.freshness, "review", testNow); got != tc.want {
			t.Errorf("%s: got vacant=%v, want %v", name, got, tc.want)
		}
	}
}
