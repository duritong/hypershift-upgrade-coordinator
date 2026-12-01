package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	configv1 "github.com/openshift/api/config/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func renderedMirrorsConfigMap(sources []upgradev1alpha1.ImageContentSource) *corev1.ConfigMap {
	idms := configv1.ImageDigestMirrorSet{TypeMeta: metav1.TypeMeta{APIVersion: "config.openshift.io/v1", Kind: "ImageDigestMirrorSet"}}
	for _, source := range sources {
		entry := configv1.ImageDigestMirrors{Source: source.Source}
		for _, mirror := range source.Mirrors {
			entry.Mirrors = append(entry.Mirrors, configv1.ImageMirror(mirror))
		}
		idms.Spec.ImageDigestMirrors = append(idms.Spec.ImageDigestMirrors, entry)
	}
	raw, _ := json.Marshal(idms)
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ignition-config-40-image-content-source", Namespace: "clusters-example", Labels: map[string]string{"hypershift.openshift.io/core-ignition-config": "true"}}, Data: map[string]string{"config": string(raw)}}
}

func TestMirrorMaterializationFence(t *testing.T) {
	desired := []upgradev1alpha1.ImageContentSource{{Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"}}}
	old := []upgradev1alpha1.ImageContentSource{{Source: desired[0].Source, Mirrors: []string{"registry.example.com/old"}}}
	for _, tc := range []struct {
		name      string
		desired   []upgradev1alpha1.ImageContentSource
		cm        *corev1.ConfigMap
		wantReady bool
	}{
		{"missing", desired, nil, false},
		{"current", desired, renderedMirrorsConfigMap(desired), true},
		{"stale content", desired, renderedMirrorsConfigMap(old), false},
		{"clear waits for deletion", []upgradev1alpha1.ImageContentSource{}, renderedMirrorsConfigMap(old), false},
		{"clear after deletion", []upgradev1alpha1.ImageContentSource{}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseVerifyingControlPlane)
			hcu.Spec.ControlPlane.ImageContentSources = &tc.desired
			c := &regressionClient{}
			if tc.cm != nil {
				c.objects = []client.Object{tc.cm}
			}
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			err := r.verifyCPOImageContentSourcesConfigMap(context.Background(), hcu)
			if (err == nil) != tc.wantReady {
				t.Fatalf("ready=%v, want %v: %v", err == nil, tc.wantReady, err)
			}
		})
	}
	for _, defect := range []string{"old invented name", "wrong kind", "missing label", "terminating", "malformed"} {
		t.Run(defect, func(t *testing.T) {
			cm := renderedMirrorsConfigMap(desired)
			switch defect {
			case "old invented name":
				cm.Name = "ignition-config-image-content-sources"
			case "wrong kind":
				cm.Data["config"] = `{"apiVersion":"v1","kind":"ConfigMap"}`
			case "missing label":
				cm.Labels = nil
			case "terminating":
				now := metav1.Now()
				cm.DeletionTimestamp = &now
			case "malformed":
				cm.Data["config"] = "["
			}
			hcu := regressionHCU(upgradev1alpha1.PhaseVerifyingControlPlane)
			hcu.Spec.ControlPlane.ImageContentSources = &desired
			c := &regressionClient{objects: []client.Object{cm}}
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if err := r.verifyCPOImageContentSourcesConfigMap(context.Background(), hcu); err == nil {
				t.Fatal("accepted invalid materialization")
			}
		})
	}
}

// HyperShift can refresh readiness for a pause/unpause generation before it sees
// the changed core ignition ConfigMap. Preserve hashes to model that race.
func publishOldConfigReady(f *upgradeFlow, name string) {
	np := f.object("NodePool", name)
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, item := range conditions {
		item.(map[string]interface{})["observedGeneration"] = np.GetGeneration()
	}
	_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
	f.publish(np)
}

func TestIDMSRolloutHonorsGroupsConcurrencyAndBaseline(t *testing.T) {
	for _, strategy := range []string{"Replace", "InPlace"} {
		t.Run(strategy, func(t *testing.T) {
			f := newUpgradeFlow(t, false, strategy, 3, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			later := metav1.NewTime(f.clock.Now().Add(time.Hour))
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "first"}, {Name: "later", StartAt: &later}}
			f.publish(hcu)
			for i := range 3 {
				np := f.object("NodePool", fmt.Sprintf("pool-%d", i))
				group := "first"
				if i == 2 {
					group = "later"
				}
				np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": group})
				f.publish(np)
			}
			f.until(upgradev1alpha1.PhaseCompleted)
			hcu = f.hcu()
			hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"}}}
			f.publish(hcu)
			f.step()
			f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
			for i := range 3 {
				publishOldConfigReady(f, fmt.Sprintf("pool-%d", i))
			}
			createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))
			f.until(upgradev1alpha1.PhaseUpgradingNodePools)
			f.step()
			assertLock := func(name string, locked bool) {
				t.Helper()
				np := f.object("NodePool", name)
				if (np.GetAnnotations()[workerLockOwner] != "") != locked {
					t.Fatalf("%s locked=%v, want %v", name, np.GetAnnotations()[workerLockOwner] != "", locked)
				}
			}
			assertLock("pool-0", false)
			assertLock("pool-1", true)
			assertLock("pool-2", true)
			// Fresh readiness at the old hash must neither complete nor free a slot.
			publishOldConfigReady(f, "pool-0")
			f.step()
			assertLock("pool-1", true)
			assertLock("pool-2", true)
			if f.hcu().Status.Phase == upgradev1alpha1.PhaseCompleted {
				t.Fatal("completed using pre-IDMS evidence")
			}
			completeConfigWorker(f, "pool-0", "mirrors-new")
			f.step()
			assertLock("pool-1", false)
			assertLock("pool-2", true)
			completeConfigWorker(f, "pool-1", "mirrors-new")
			f.step()
			assertLock("pool-2", true)
			f.clock.Step(time.Hour)
			f.step()
			assertLock("pool-2", false)
			completeConfigWorker(f, "pool-2", "mirrors-new")
			f.until(upgradev1alpha1.PhaseCompleted)
			for _, status := range f.hcu().Status.NodePoolStatuses {
				if status.ConfigRollout || status.BaselineRolloutConfig != "" || status.Nodes.Updated != status.Nodes.Total {
					t.Fatalf("uncleared completion proof: %+v", status)
				}
			}
		})
	}
}

func TestMidflightMirrorEditReentersControlPlane(t *testing.T) {
	for _, phase := range []upgradev1alpha1.UpgradePhase{upgradev1alpha1.PhaseVerifyingControlPlane, upgradev1alpha1.PhaseUpgradingNodePools} {
		t.Run(string(phase), func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			f.publish(hcu)
			f.until(upgradev1alpha1.PhaseCompleted)
			hcu = f.hcu()
			hcu.Status.Phase = phase
			hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"}}}
			f.publish(hcu)
			f.step()
			if f.hcu().Status.Phase != upgradev1alpha1.PhasePendingSchedule {
				t.Fatalf("did not replan: %+v", f.hcu().Status)
			}
			if f.object("NodePool", "pool-0").GetAnnotations()[workerLockOwner] == "" {
				t.Fatal("workers not locked before changed mirror plan")
			}
			if hcImageContentSourcesMatch(f.object("HostedCluster", "example"), hcu.Spec.ControlPlane.ImageContentSources) {
				t.Fatal("changed mirrors applied before CP phase")
			}
			f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
			if !hcImageContentSourcesMatch(f.object("HostedCluster", "example"), hcu.Spec.ControlPlane.ImageContentSources) {
				t.Fatal("changed mirrors never applied")
			}
		})
	}
}

func TestLegacyCompletedConfigPlanIsApplied(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	immutable := true
	outgoingSnap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "example-outgoing-huc-0000000000",
			Namespace:   "clusters",
			Labels:      map[string]string{configSnapshotLabel: "true"},
			Annotations: map[string]string{configSnapshotOwnerAnnotation: "clusters/example", configSnapshotSourceAnnotation: "outgoing"},
		},
		Immutable: &immutable,
		Data:      map[string]string{"config": validKubeletPayload("outgoing", "200Mi")},
	}
	createCM(f, outgoingSnap)

	hcu = f.hcu()
	hcu.Status.CompletedPlanHash = ""
	hcu.Status.ManagedConfigMaps = []string{outgoingSnap.Name}
	cm := testMutableConfigMap("desired", "clusters", "config", validKubeletPayload("desired", "300Mi"))
	createCM(f, cm)
	wantSnap := snapshotName("example", cm, false)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "desired"}}}}
	f.publish(hcu)
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks || len(f.hcu().Status.ManagedConfigMaps) != 1 {
		t.Fatalf("legacy plan was certified or inventory lost: %+v", f.hcu().Status)
	}
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	if len(f.hcu().Status.ManagedConfigMaps) != 2 {
		t.Fatalf("expected outgoing and new snapshot in inventory during rollout, got: %v", f.hcu().Status.ManagedConfigMaps)
	}
	f.step()
	refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config")
	if len(refs) != 1 || refs[0].Name != wantSnap {
		t.Fatalf("legacy plan not applied with snapshot %q: %v", wantSnap, refs)
	}
	completeConfigWorker(f, "pool-0", "new-config")
	f.until(upgradev1alpha1.PhaseCompleted)
	if inv := f.hcu().Status.ManagedConfigMaps; len(inv) != 1 || inv[0] != wantSnap {
		t.Fatalf("outgoing snapshot was not garbage-collected on completion: %v", inv)
	}
	assertSnapshotExists(t, f.c, "clusters", outgoingSnap.Name, "clusters/example", "outgoing", false)
	assertSnapshotExists(t, f.c, "clusters", wantSnap, "clusters/example", "desired", true)
}

func TestUserPausedPoolDoesNotStarveConfigRolloutConcurrency(t *testing.T) {
	for _, mode := range []string{"config", "idms"} {
		t.Run(mode, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 2, 1)
			cm := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
			createCM(f, cm)

			np0 := f.object("NodePool", "pool-0")
			np0.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "first"})
			f.publish(np0)

			// pool-1 is independently paused by an SRE ("true") in a later group.
			np1 := f.object("NodePool", "pool-1")
			np1.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "second"})
			_ = unstructured.SetNestedField(np1.Object, "true", "spec", "pausedUntil")
			f.publish(np1)

			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "first"}, {Name: "second"}}
			if mode == "config" {
				hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
				hcu.Spec.NodePoolGroups[1].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
			} else {
				hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{
					Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/mirror"},
				}}
			}
			f.publish(hcu)

			if mode == "idms" {
				f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
				createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))
			}
			f.until(upgradev1alpha1.PhaseUpgradingNodePools)
			f.step()

			// pool-0 MUST actuate into Upgrading, NOT starve in WaitingForConcurrency!
			got := f.hcu()
			if got.Status.NodePoolStatuses[0].Phase != "Upgrading" {
				t.Fatalf("pool-0 phase = %q, want Upgrading (starved by user-paused pool-1: %+v)", got.Status.NodePoolStatuses[0].Phase, got.Status.NodePoolStatuses)
			}
			if f.object("NodePool", "pool-0").GetAnnotations()[workerLockOwner] != "" {
				t.Fatal("pool-0 remained HUC-locked instead of actuating")
			}

			// Complete pool-0; pool-1 now blocks on user pause until unpaused.
			completeConfigWorker(f, "pool-0", "updated-cfg")
			f.step()
			if f.hcu().Status.NodePoolStatuses[1].Phase != "Blocked" {
				t.Fatalf("pool-1 phase = %q, want Blocked on independent user pause", f.hcu().Status.NodePoolStatuses[1].Phase)
			}
		})
	}
}

func TestRevertImageContentSourcesClearsBaselineAndRollsBackUpdatedGroup(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 2, 1)
	for i, grp := range []string{"first", "second"} {
		np := f.object("NodePool", fmt.Sprintf("pool-%d", i))
		np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": grp})
		f.publish(np)
	}
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "first"}, {Name: "second"}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// Roll out mirrors M2: let Group 1 (pool-0) complete M2 while Group 2 (pool-1) stays locked on old rollout-4.20.0!
	later := metav1.NewTime(f.clock.Now().Add(time.Hour))
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[1].StartAt = &later
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{
		Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/m2"},
	}}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // unlocks pool-0
	completeConfigWorker(f, "pool-0", "m2-hash")
	f.step() // pool-0 Completed (at rollout-m2-hash); pool-1 Scheduled (still locked at rollout-4.20.0!)

	// Revert mirrors back to empty [] (original cluster baseline before M2)
	hcu = f.hcu()
	emptyMirrors := []upgradev1alpha1.ImageContentSource{}
	hcu.Spec.ControlPlane.ImageContentSources = &emptyMirrors
	hcu.Spec.NodePoolGroups[1].StartAt = nil
	f.publish(hcu)
	f.step() // re-enters PreflightChecks
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)

	// Simulate CPO deleting ignition-config-40-image-content-source
	_ = f.c.Delete(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: "ignition-config-40-image-content-source", Namespace: "clusters-example",
	}})
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // unlocks pool-0 (must roll back from rollout-m2-hash!)

	if f.hcu().Status.Phase == upgradev1alpha1.PhaseCompleted {
		t.Fatal("pool-0 on M2 should not complete before rolling back to cleared mirrors")
	}
	completeConfigWorker(f, "pool-0", "4.20.0")
	// pool-1 NEVER left rollout-4.20.0 (which already matches empty mirrors): it must unlock and complete without deadlocking!
	publishOldConfigReady(f, "pool-1")
	f.until(upgradev1alpha1.PhaseCompleted)
}

func TestMidflightMirrorEditDuringActiveCPVersionHopDoesNotBlock(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)

	// Simulate normal transient CP rollout conditions (Available=False, Degraded=True) while 4.20 -> 4.21 is in flight.
	hc := f.object("HostedCluster", "example")
	_ = unstructured.SetNestedSlice(hc.Object, []interface{}{
		map[string]interface{}{"type": "Available", "status": "False", "reason": "KASRestarting", "observedGeneration": hc.GetGeneration()},
		map[string]interface{}{"type": "Degraded", "status": "True", "reason": "UnavailableReplicas", "observedGeneration": hc.GetGeneration()},
	}, "status", "conditions")
	f.publish(hc)

	// User edits imageContentSources while CP version hop 4.20 -> 4.21 is actively rolling out.
	hcu := f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{
		Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"},
	}}
	f.publish(hcu)
	f.step()

	if f.hcu().Status.Phase == upgradev1alpha1.PhaseBlocked {
		t.Fatalf("mid-flight mirror edit during active CP version rollout falsely triggered PhaseBlocked: %s", f.hcu().Status.Message)
	}
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("phase = %s, want VerifyingControlPlane while CP hop finishes", f.hcu().Status.Phase)
	}

	// Now CP hop 4.21 finishes and becomes healthy; HUC must apply mirrors before touching workers!
	f.publish(f.completeCP())
	f.step() // rewinds to PreflightChecks now that cpHopInFlight is false
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	if !hcImageContentSourcesMatch(f.object("HostedCluster", "example"), hcu.Spec.ControlPlane.ImageContentSources) {
		t.Fatal("mirrors were not applied to HostedCluster after CP version hop finished")
	}
	createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
}

func TestMidflightMirrorEditWaitsForManagementCPSettlementAndAdoption(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)

	// Guest status.version.history completes on 4.21.0 BEFORE management controlPlaneVersion/CPCs finish,
	// while UnavailableReplicas still holds HostedCluster Degraded=True!
	hc := f.object("HostedCluster", "example")
	_ = unstructured.SetNestedSlice(hc.Object, []interface{}{
		map[string]interface{}{
			"state": "Completed", "image": regressionImage("4.21.0"),
			"version": "4.21.0", "completionTime": "2026-01-01T00:05:00Z",
		},
	}, "status", "version", "history")
	_ = unstructured.SetNestedSlice(hc.Object, []interface{}{
		map[string]interface{}{
			"state": "Partial", "image": regressionImage("4.21.0"),
			"version": "4.21.0",
		},
	}, "status", "controlPlaneVersion", "history")
	_ = unstructured.SetNestedSlice(hc.Object, []interface{}{
		map[string]interface{}{"type": "Available", "status": "True", "reason": "AsExpected", "observedGeneration": hc.GetGeneration()},
		map[string]interface{}{"type": "Degraded", "status": "True", "reason": "UnavailableReplicas", "observedGeneration": hc.GetGeneration()},
	}, "status", "conditions")
	f.publish(hc)
	setFlowGuestRelease(f.guest, regressionImage("4.21.0"))

	// Edit imageContentSources while management CP is still settling.
	hcu := f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{
		Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"},
	}}
	f.publish(hcu)
	f.step()
	if f.hcu().Status.Phase == upgradev1alpha1.PhaseBlocked {
		t.Fatalf("premature cpHopInFlight=false rewound into PhaseBlocked: %s", f.hcu().Status.Message)
	}
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("phase = %s, want VerifyingControlPlane while management CP settles", f.hcu().Status.Phase)
	}

	// Also verify UpgradingControlPlane adopts an already-in-flight hop even when imageContentSources differs!
	hcu = f.hcu()
	hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingControlPlane
	f.publish(hcu)
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("UpgradingControlPlane failed to adopt in-flight hop with pending mirrors: phase=%s msg=%s", f.hcu().Status.Phase, f.hcu().Status.Message)
	}

	// Now management CP finishes settling: HUC rewinds, locks workers, and applies mirrors!
	cpc := f.completeCP()
	f.step() // observes HCP generation/version, waits on stale CPC
	f.publish(cpc)
	f.step() // management CP now settled -> rewinds to PreflightChecks
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	if !hcImageContentSourcesMatch(f.object("HostedCluster", "example"), hcu.Spec.ControlPlane.ImageContentSources) {
		t.Fatal("mirrors not applied after management CP settled")
	}
}
