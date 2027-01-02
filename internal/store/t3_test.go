//go:build unix

package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestAssignBatch(t *testing.T) {
	first := BatchDelivery{Lineage: "first", Generation: 1, DeliveryKey: "delivery-1"}
	second := BatchDelivery{Lineage: "second", Generation: 1, DeliveryKey: "delivery-2"}
	pinned := second
	pinned.RetainedHost = "linux-1"
	gone := pinned
	gone.RetainedEnvironmentID = "gone"
	for name, tc := range map[string]struct {
		deliveries []BatchDelivery
		cpu        float64
		outcomes   []scorer.Outcome
	}{
		"partial wave":         {[]BatchDelivery{first, second}, 0, []scorer.Outcome{scorer.OutcomePlaced, scorer.OutcomeQueued}},
		"retained first":       {[]BatchDelivery{first, pinned}, 0, []scorer.Outcome{scorer.OutcomeQueued, scorer.OutcomePlaced}},
		"retained unreachable": {[]BatchDelivery{gone, first}, 0, []scorer.Outcome{scorer.OutcomeRetainedHostUnreachable, scorer.OutcomePlaced}},
		"retained load":        {[]BatchDelivery{pinned}, 95, []scorer.Outcome{scorer.OutcomeQueued}},
		"retained host lost":   {[]BatchDelivery{pinned}, 0, []scorer.Outcome{scorer.OutcomePlaced}},
		"host unregistered":    {[]BatchDelivery{first}, 0, []scorer.Outcome{scorer.OutcomePlaced}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			st := openStore(t, filepath.Join(privateTempDir(t), "fleet.db"))
			now := func() time.Time { return testNow }
			cpu := tc.cpu
			change := func(*scorer.Host) {}
			fleet := func() []scorer.Host {
				h := testFleet("boot")()[0]
				h.Config.EnvironmentID = "env"
				h.Config.CapacityUnits = 1
				h.Now = testNow
				h.Report.CPUUsedPercent = &cpu
				h.Report.T3 = &telemetry.T3Report{SampledAt: testNow, EnvironmentID: "env", Projects: []telemetry.T3Project{{CanonicalKey: "github.com/org/repo", WorkspaceRoot: "/projects/repo"}}}
				h.Report.SampledAt = testNow
				change(&h)
				return []scorer.Host{h}
			}
			b := BatchRequest{BatchRunID: "batch", BatchKey: "key", Repo: "Org/Repo", CheckoutDir: "repo", ControllerHost: "linux-1", ControllerEnvironmentID: "env", Deliveries: tc.deliveries}
			assign := func() []BatchItem {
				t.Helper()
				items, err := st.AssignBatch(ctx, b, now, fleet, testAgingRate)
				if err != nil || len(items) != len(b.Deliveries) {
					t.Fatalf("AssignBatch: %v %v", items, err)
				}
				return items
			}
			items := assign()
			if err := st.MarkSilent(ctx, testNow.Add(24*time.Hour), func(string) (time.Time, bool) { return testNow, true }); err != nil {
				t.Fatal(err)
			}
			again := assign()
			for i, want := range tc.outcomes {
				item := items[i]
				if item.Outcome != want || again[i].Outcome != want || item.ReservationID != again[i].ReservationID || item.DeliveryKey != b.Deliveries[i].DeliveryKey {
					t.Fatalf("item %d: got %+v then %+v, want %s", i, item, again[i], want)
				}
				if want == scorer.OutcomePlaced {
					res, err := st.Reservation(ctx, item.ReservationID)
					if err != nil || res.ExpiresAt != nil || res.State != StateActive || item.LeaseID == "" || item.LeaseID != again[i].LeaseID || item.AssignmentID != again[i].AssignmentID {
						t.Fatalf("replay after silence: %+v %v", res, err)
					}
				}
			}
			conflict := b
			conflict.BatchRunID = "different"
			if _, err := st.AssignBatch(ctx, conflict, now, fleet, testAgingRate); !errors.Is(err, ErrConflict) {
				t.Fatalf("conflict: %v", err)
			}
			switch name {
			case "retained load":
				cpu = 0
				if placed := assign()[0]; placed.Outcome != scorer.OutcomePlaced || !placed.Retained {
					t.Fatalf("retained after load: %+v", placed)
				}
			case "retained host lost", "host unregistered":
				proof := telemetry.T3RunProof{ReservationID: items[0].ReservationID, BatchRunID: b.BatchRunID, DeliveryKey: items[0].DeliveryKey, ActiveRunIDs: []string{"child"}}
				if err := st.ApplyT3RunProofs(ctx, b.ControllerHost, []telemetry.T3RunProof{proof}, testNow); err != nil {
					t.Fatal(err)
				}
				change = func(h *scorer.Host) { h.Freshness = telemetry.FreshnessStale }
				if stale := assign()[0]; stale.Outcome != scorer.OutcomeQueued || len(st.WorkflowLeases()) != 1 {
					t.Fatalf("stale host: %+v", stale)
				}
				want := scorer.OutcomeRetainedHostUnreachable
				change = func(h *scorer.Host) { h.Config.EnvironmentID = "" }
				if name == "host unregistered" {
					want = scorer.OutcomeRejected
					change = func(h *scorer.Host) { h.Config.Host = "linux-2" }
				}
				for range 2 {
					lost := assign()[0]
					res, err := st.Reservation(ctx, lost.ReservationID)
					occupancy, occupancyErr := st.Occupancy(ctx)
					if lost.Outcome != want || lost.Reason == "" || err != nil || res.State != StateFailed || occupancyErr != nil || len(occupancy) != 0 || len(st.WorkflowLeases()) != 0 {
						t.Fatalf("lost host: %+v, %+v, %+v, %v %v", lost, res, occupancy, err, occupancyErr)
					}
				}
				calls := 0
				change = func(h *scorer.Host) {
					if calls++; calls > 1 {
						h.Freshness = telemetry.FreshnessStale
					}
				}
				b.Deliveries = []BatchDelivery{{Lineage: "third", Generation: 1, DeliveryKey: "delivery-3"}}
				if placed := assign()[0]; placed.Outcome != scorer.OutcomePlaced {
					t.Fatalf("one snapshot: %+v", placed)
				}
			case "partial wave":
				if _, err := st.ReleaseAssignment(ctx, items[0].AssignmentID, testNow); err != nil {
					t.Fatal(err)
				}
				if err := st.Dispatch(ctx, now, fleet, testAgingRate); err != nil {
					t.Fatal(err)
				}
				if next := assign(); next[0].Outcome != outcomeReleased || next[1].Outcome != scorer.OutcomePlaced || next[1].ReservationID != items[1].ReservationID {
					t.Fatalf("after release: %+v", next)
				}
			case "retained first":
				checks, err := st.OpenT3RunChecks(ctx)
				if err != nil || len(checks) != 2 || checks[0].DeliveryKey != pinned.DeliveryKey {
					t.Fatalf("checks: %+v %v", checks, err)
				}
				var proofs []telemetry.T3RunProof
				for _, c := range checks {
					proofs = append(proofs, telemetry.T3RunProof{ReservationID: c.ReservationID, BatchRunID: c.BatchRunID, DeliveryKey: c.DeliveryKey, Ended: true})
				}
				if err := st.ApplyT3RunProofs(ctx, "other", proofs, testNow); err != nil {
					t.Fatal(err)
				}
				if open, err := st.OpenT3RunChecks(ctx); err != nil || len(open) != 2 {
					t.Fatalf("wrong controller: %v %v", open, err)
				}
				proof := proofs[0]
				proof.DeliveryRunID = "ended-parent"
				proof.ActiveRunIDs = []string{"active-grandchild"}
				proof.Ended = false
				if err := st.ApplyT3RunProofs(ctx, b.ControllerHost, []telemetry.T3RunProof{proof}, testNow); err != nil {
					t.Fatal(err)
				}
				if leases := st.WorkflowLeases(); len(leases) != 1 || leases[0].LeaseID != items[1].LeaseID || leases[0].ActiveRunIDs[0] != "active-grandchild" {
					t.Fatalf("active child: %+v", leases)
				}
				if err := st.ApplyT3RunProofs(ctx, b.ControllerHost, proofs, testNow); err != nil {
					t.Fatal(err)
				}
				if final := assign(); final[0].Outcome != outcomeReleased || final[1].Outcome != outcomeReleased || len(st.WorkflowLeases()) != 0 {
					t.Fatalf("after proof: %+v", final)
				}
				if open, err := st.OpenT3RunChecks(ctx); err != nil || len(open) != 0 {
					t.Fatalf("still open: %+v %v", open, err)
				}
			}
		})
	}
}
