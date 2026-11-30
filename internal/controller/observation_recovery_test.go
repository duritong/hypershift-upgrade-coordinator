package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestReplanObservationRetiresOnlyQuiescentOwnedRollouts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		phase  string
		timed  bool
		paused bool
	}{
		{"upgrading-before-start-time", "Upgrading", false, false},
		{"upgrading-with-start-time", "Upgrading", true, false},
		{"blocked-with-start-time", "Blocked", true, false},
		{"paused-replan", "Blocked", true, true},
	} {
		for _, recovered := range []bool{false, true} {
			state := "outstanding"
			if recovered {
				state = "recovered"
			}
			t.Run(tc.name+"/"+state, func(t *testing.T) {
				f := newUpgradeFlow(t, false, "InPlace", 1, 1)
				hcu := f.hcu()
				hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
				oldTarget := regressionImage("4.20.0")
				st := upgradev1alpha1.NodePoolUpgradeStatus{
					Name: "pool-0", Group: "default", Phase: tc.phase,
					TargetReleaseImage: oldTarget, Blockers: []string{"previous worker rollout outstanding"},
				}
				if tc.timed {
					start := metav1.NewTime(f.clock.Now().Add(-time.Hour))
					st.StartTime = &start
				}
				hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{st}
				if tc.paused {
					pause := "true"
					hcu.Spec.PausedUntil = &pause
				}
				f.publish(hcu)

				if !recovered {
					ms := &unstructured.Unstructured{}
					ms.SetGroupVersionKind(gvkMachineSet)
					f.get(ms, "clusters-example", "pool-0")
					_ = unstructured.SetNestedField(ms.Object, int64(0), "status", "readyReplicas")
					f.publish(ms)
				}
				// This gate returns before reconcileWorkerQuiescenceGate. Observations
				// must still retire a completed old rollout without losing a live one.
				hc := f.object("HostedCluster", "example")
				setObservedCondition(hc, "ClusterVersionUpgradeable", "False", hc.GetGeneration())
				f.publish(hc)
				f.step()
				got := f.hcu()
				if !tc.paused && !strings.Contains(got.Status.Message, "Upgradeable") {
					t.Fatalf("earlier gate did not hold: %s", got.Status.Message)
				}
				pool := got.Status.NodePoolStatuses[0]
				if recovered {
					if pool.Phase != "WaitingForGroup" || pool.StartTime != nil || len(pool.Blockers) != 0 || pool.TargetReleaseImage != got.Spec.TargetReleaseImage {
						t.Fatalf("recovered replan retained old work: %+v", pool)
					}
					if got.Status.NodeBlockersSummary != "None" {
						t.Fatalf("recovered blocker summary: %s", got.Status.NodeBlockersSummary)
					}
				} else if pool.Phase != tc.phase || pool.TargetReleaseImage != oldTarget || (pool.StartTime != nil) != tc.timed || len(pool.Blockers) == 0 {
					t.Fatalf("outstanding rollout lost ownership/evidence: %+v", pool)
				}
				image, _, _ := unstructured.NestedString(f.object("HostedCluster", "example").Object, "spec", "release", "image")
				if image != oldTarget {
					t.Fatalf("observation actuated the control plane: %s", image)
				}
			})
		}
	}
}

func TestResumePendingScheduleRefreshesCompletedMachineDrains(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	hcu := f.hcu()
	future := metav1.NewTime(f.clock.Now().Add(time.Hour))
	hcu.Spec.ControlPlane.StartAt = &future
	f.publish(hcu)
	f.until(upgradev1alpha1.PhasePendingSchedule)
	hcu = f.hcu()
	hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
		Name: "pool-0", Group: "default", Phase: "WaitingForGroup", TargetReleaseImage: hcu.Spec.TargetReleaseImage,
	}}
	pause := "true"
	hcu.Spec.PausedUntil = &pause
	f.publish(hcu)
	now := f.clock.Now()
	machine := deletingMachineFixture("pool-0-draining", "clusters/pool-0", "worker-0", now, now, "", "DrainingSucceeded", "False", "DrainingFailed", "PDB prevents eviction")
	if err := f.c.Create(context.Background(), machine); err != nil {
		t.Fatal(err)
	}
	f.step()
	if got := f.hcu(); got.Status.AggregatedNodeStatus.DrainBlocked != 1 || len(got.Status.NodePoolStatuses[0].Drains) != 1 {
		t.Fatalf("paused drain not observed: %+v", got.Status)
	}
	if err := f.c.Delete(context.Background(), machine); err != nil {
		t.Fatal(err)
	}
	hcu = f.hcu()
	hcu.Spec.PausedUntil = nil
	f.publish(hcu)
	f.step()
	got := f.hcu()
	if got.Status.Phase != upgradev1alpha1.PhasePendingSchedule {
		t.Fatalf("phase=%s", got.Status.Phase)
	}
	pool := got.Status.NodePoolStatuses[0]
	if len(pool.Drains) != 0 || pool.Nodes.Draining != 0 || pool.Nodes.DrainBlocked != 0 || got.Status.AggregatedNodeStatus.Draining != 0 || got.Status.AggregatedNodeStatus.DrainBlocked != 0 {
		t.Fatalf("completed Machine drain survived schedule resume: pool=%+v aggregate=%+v", pool, got.Status.AggregatedNodeStatus)
	}
}

func TestPausedCompletedWorkersClearEvictionDiagnostics(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	f.r.LogScraper = &DefaultMockLogScraper{MockLogs: "2026-01-01T00:00:00Z\terror when evicting pods/stuck-pod from node worker-0"}
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingNodePools
	start := metav1.NewTime(f.clock.Now().Add(-time.Minute))
	hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
		Name: "pool-0", Phase: "Upgrading", StartTime: &start, TargetReleaseImage: hcu.Spec.TargetReleaseImage,
	}}
	pause := "true"
	hcu.Spec.PausedUntil = &pause
	f.publish(hcu)
	f.step()
	got := f.hcu()
	if got.Status.NodePoolStatuses[0].Phase != "Completed" || got.Status.DrainDiagnostics != nil || got.Status.NodeBlockersSummary != "None" {
		t.Fatalf("completed paused workers retain eviction warning: %+v", got.Status)
	}
}
