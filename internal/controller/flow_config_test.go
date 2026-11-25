package controller

import (
	"context"
	"fmt"
	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"testing"
	"time"
)

func createCM(f *upgradeFlow, cm *corev1.ConfigMap) {
	_ = f.c.Create(context.Background(), cm)
}

func validKubeletPayload(name, mem string) string {
	return fmt.Sprintf(`apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
  name: %s
spec:
  kubeletConfig:
    evictionHard:
      memory.available: %s`, name, mem)
}

func completeConfigWorker(f *upgradeFlow, name, configHash string) {
	np := f.object("NodePool", name)
	annotations := np.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[workerCurrentConfig] = configHash
	annotations[workerCurrentRolloutConfig] = "rollout-" + configHash
	delete(annotations, workerInProgressRolloutConfig)
	np.SetAnnotations(annotations)
	np.SetGeneration(np.GetGeneration() + 1)
	condMap := map[string]string{"Ready": "True", "UpdatingVersion": "False", "UpdatingConfig": "False"}
	if len(extractLocalRefs(np, "spec", "tuningConfig")) > 0 {
		condMap["ValidTuningConfig"] = "True"
	}
	conditions := []interface{}{}
	for typ, status := range condMap {
		conditions = append(conditions, map[string]interface{}{
			"type": typ, "status": status, "observedGeneration": np.GetGeneration(),
			"reason": "AsExpected", "lastTransitionTime": "2026-01-01T00:00:00Z",
		})
	}
	_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
	f.publish(np)

	ms := &unstructured.Unstructured{}
	strategy, _, _ := unstructured.NestedString(np.Object, "spec", "management", "upgradeType")
	ms.SetGroupVersionKind(gvkMachineDeployment)
	if strategy == "InPlace" {
		ms.SetGroupVersionKind(gvkMachineSet)
	}
	f.get(ms, "clusters-example", name)
	msAnnos := ms.GetAnnotations()
	if msAnnos == nil {
		msAnnos = map[string]string{}
	}
	msAnnos[workerTargetRolloutConfig] = "rollout-" + configHash + "-v"
	if strategy == "InPlace" {
		msAnnos[workerCurrentConfig] = configHash
		msAnnos[workerTargetConfig] = configHash
		delete(msAnnos, workerInPlaceUpgradeFalse)
		delete(msAnnos, workerInPlaceUpgradeTrue)
	}
	ms.SetAnnotations(msAnnos)
	_ = unstructured.SetNestedField(ms.Object, "user-data-"+name+"-"+configHash, "spec", "template", "spec", "bootstrap", "dataSecretName")
	ms.SetGeneration(ms.GetGeneration() + 1)
	_ = unstructured.SetNestedField(ms.Object, ms.GetGeneration(), "status", "observedGeneration")
	f.publish(ms)
}

// EC-1: Day-1 Bootstrap with configs (installing cluster completes with zero mutations).
func TestDay1BootstrapWithConfigs(t *testing.T) {
	cm := testImmutableConfigMap("initial-kc", "clusters", "config", validKubeletPayload("initial-kc", "200Mi"))
	f := newUpgradeFlow(t, false, "Replace", 2, 1)

	// Configure initial configs on NodePools and HCU
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "initial-kc"}}},
	}
	f.publish(hcu)
	createCM(f, cm)

	for i := range 2 {
		np := f.object("NodePool", fmt.Sprintf("pool-%d", i))
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "initial-kc"}}, "spec", "config")
		f.publish(np)
	}

	// 1. HostedCluster in initial installation
	hc := f.object("HostedCluster", "example")
	unstructured.RemoveNestedField(hc.Object, "status", "version", "history")
	_ = unstructured.SetNestedSlice(hc.Object, []interface{}{map[string]interface{}{"type": "Progressing", "status": "True"}}, "status", "conditions")
	f.publish(hc)

	writesBefore := f.c.writes
	f.step() // "" -> Idle -> PreflightChecks
	f.step() // PreflightChecks -> Installing
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseInstalling {
		t.Fatalf("phase = %s, want Installing", f.hcu().Status.Phase)
	}
	if f.c.writes != writesBefore {
		t.Fatalf("mutations made during installation: %d", f.c.writes-writesBefore)
	}

	// 2. Installation completes
	for _, field := range []string{"version", "controlPlaneVersion"} {
		_ = unstructured.SetNestedSlice(hc.Object, []interface{}{
			map[string]interface{}{
				"state": "Completed", "image": regressionImage("4.20.0"),
				"version": "4.20.0", "completionTime": "2026-01-01T00:00:00Z",
			},
		}, "status", field, "history")
	}
	setHealthyHostedClusterStatus(hc, f.clock.Now())
	f.publish(hc)

	f.until(upgradev1alpha1.PhaseCompleted)
	if f.hcu().Status.CompletedPlanHash == "" {
		t.Fatal("expected completedPlanHash to be recorded on Day-1 completion")
	}
	if f.c.writes != writesBefore {
		t.Fatalf("expected 0 writes to HC/NP during Day-1 adoption, got %d", f.c.writes-writesBefore)
	}
}

// EC-10: Same-version config rollout node counts (Nodes.Updated advances accurately).
func TestConfigOnlyRolloutNodeCounts(t *testing.T) {
	cmV1 := testImmutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-v1"}}, "spec", "config")
	f.publish(np)

	// Complete initial baseline
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// Day-2 config change: update to kc-v2
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step() // completed -> preflight

	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("phase = %s, want PreflightChecks after plan change", f.hcu().Status.Phase)
	}

	f.step() // preflight -> upgrading nodepools
	f.step() // actuation happens

	np = f.object("NodePool", "pool-0")
	cfgRefs := extractLocalRefs(np, "spec", "config")
	if len(cfgRefs) != 1 || cfgRefs[0].Name != "kc-v2" {
		t.Fatalf("pool-0 spec.config = %v, want [kc-v2]", cfgRefs)
	}

	// Verify InPlace progress reporting
	ms := &unstructured.Unstructured{}
	ms.SetGroupVersionKind(gvkMachineSet)
	f.get(ms, "clusters-example", "pool-0")
	msAnnos := ms.GetAnnotations()
	msAnnos[workerInPlaceUpgradeTrue] = "Nodepool update in progress. Target Config version: new-hash. Total Nodes: 1. Upgraded: 0"
	msAnnos[workerTargetConfig] = "new-hash"
	ms.SetAnnotations(msAnnos)
	f.publish(ms)

	f.step()
	if f.hcu().Status.NodePoolStatuses[0].Nodes.Updated != 0 {
		t.Fatalf("updated = %d, want 0 during initial in-place config rollout", f.hcu().Status.NodePoolStatuses[0].Nodes.Updated)
	}

	// 1 node finishes
	completeConfigWorker(f, "pool-0", "new-hash")

	f.step()
	f.until(upgradev1alpha1.PhaseCompleted)
	if f.hcu().Status.NodePoolStatuses[0].Nodes.Updated != 1 {
		t.Fatalf("updated = %d, want 1 upon completion", f.hcu().Status.NodePoolStatuses[0].Nodes.Updated)
	}
}

// EC-13: Consecutive same-version config updates (Completed -> v2 -> Completed -> v3).
func TestConsecutiveSameVersionConfigRollouts(t *testing.T) {
	cmV1 := testImmutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	cmV3 := testImmutableConfigMap("kc-v3", "clusters", "config", validKubeletPayload("kc-v3", "400Mi"))

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)
	createCM(f, cmV3)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-v1"}}, "spec", "config")
	f.publish(np)

	// Baseline v1
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)
	hash1 := f.hcu().Status.CompletedPlanHash

	// Update to v2
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step() // Completed -> Preflight
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("v2 phase = %s, want PreflightChecks", f.hcu().Status.Phase)
	}
	f.step() // Preflight -> UpgradingNodePools
	f.step() // Actuate pool-0
	completeConfigWorker(f, "pool-0", "hash-v2")
	f.until(upgradev1alpha1.PhaseCompleted)
	hash2 := f.hcu().Status.CompletedPlanHash
	if hash2 == hash1 || hash2 == "" {
		t.Fatalf("hash2 %q should differ from hash1 %q", hash2, hash1)
	}

	// Update to v3
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v3"}}
	f.publish(hcu)
	f.step() // Completed -> Preflight
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("v3 phase = %s, want PreflightChecks", f.hcu().Status.Phase)
	}
	f.step() // Preflight -> UpgradingNodePools
	f.step() // Actuate pool-0
	completeConfigWorker(f, "pool-0", "hash-v3")
	f.until(upgradev1alpha1.PhaseCompleted)
	hash3 := f.hcu().Status.CompletedPlanHash
	if hash3 == hash2 || hash3 == "" {
		t.Fatalf("hash3 %q should differ from hash2 %q", hash3, hash2)
	}
}

// EC-14: Group config with per-NodePool override.
func TestGroupConfigWithPerNodePoolOverride(t *testing.T) {
	cmGroup := testImmutableConfigMap("group-kc", "clusters", "config", validKubeletPayload("group-kc", "200Mi"))
	cmOverride := testImmutableConfigMap("pool0-kc", "clusters", "config", validKubeletPayload("pool0-kc", "500Mi"))

	f := newUpgradeFlow(t, false, "InPlace", 2, 2)
	createCM(f, cmGroup)
	createCM(f, cmOverride)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "group-kc"}}},
	}
	hcu.Spec.NodePoolConfigs = []upgradev1alpha1.NodePoolConfigSpec{
		{Name: "pool-0", Config: &[]corev1.LocalObjectReference{{Name: "pool0-kc"}}},
	}
	f.publish(hcu)

	f.step() // "" -> Idle -> Preflight
	f.step() // Preflight -> UpgradingNodePools
	f.step() // UpgradingNodePools actuation

	np0 := f.object("NodePool", "pool-0")
	np1 := f.object("NodePool", "pool-1")

	refs0 := extractLocalRefs(np0, "spec", "config")
	refs1 := extractLocalRefs(np1, "spec", "config")

	if len(refs0) != 1 || refs0[0].Name != "pool0-kc" {
		t.Fatalf("pool-0 config = %v, want override [pool0-kc]", refs0)
	}
	if len(refs1) != 1 || refs1[0].Name != "group-kc" {
		t.Fatalf("pool-1 config = %v, want group default [group-kc]", refs1)
	}
}

// EC-15: Brownfield onboarding (nil preserves existing, empty slice clears).
func TestBrownfieldNilPreservesExistingAndEmptySliceClears(t *testing.T) {
	cmExisting := testImmutableConfigMap("existing-kc", "clusters", "config", validKubeletPayload("existing-kc", "200Mi"))

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmExisting)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "existing-kc"}}, "spec", "config")
	f.publish(np)

	// 1. nil config leaves existing-kc untouched
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: nil},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	np = f.object("NodePool", "pool-0")
	refs := extractLocalRefs(np, "spec", "config")
	if len(refs) != 1 || refs[0].Name != "existing-kc" {
		t.Fatalf("nil config modified live spec: %v", refs)
	}

	// 2. empty slice clears existing-kc
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{}
	f.publish(hcu)
	f.step() // Completed -> Preflight
	f.step() // Preflight -> UpgradingNodePools
	f.step() // Actuate pool-0 (clears spec.config)
	completeConfigWorker(f, "pool-0", "cleared-config")
	f.until(upgradev1alpha1.PhaseCompleted)

	np = f.object("NodePool", "pool-0")
	refs = extractLocalRefs(np, "spec", "config")
	if len(refs) != 0 {
		t.Fatalf("empty slice failed to clear config: %v", refs)
	}
}

// EC-16: Pause/Resume during config rollout.
func TestPauseResumeDuringConfigRollout(t *testing.T) {
	cmV1 := testImmutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-v1"}}, "spec", "config")
	f.publish(np)

	// Baseline v1
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// Day-2 update to v2
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step() // Completed -> Preflight
	f.step() // Preflight -> UpgradingNodePools
	f.step() // Actuate pool-0

	// Coordinator Pause while rollout is in flight
	pauseUntil := f.clock.Now().Add(time.Minute).Format(time.RFC3339)
	hcu = f.hcu()
	hcu.Spec.PausedUntil = &pauseUntil
	f.publish(hcu)
	f.step()

	if f.hcu().Status.Phase != upgradev1alpha1.PhasePaused || f.hcu().Status.PhaseBeforePause != upgradev1alpha1.PhaseUpgradingNodePools {
		t.Fatalf("expected Paused phase with PhaseBeforePause=UpgradingNodePools, got: %+v", f.hcu().Status)
	}

	// Advance clock past expiration
	f.clock.Step(61 * time.Second)
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools {
		t.Fatalf("expected resume to UpgradingNodePools, got: %s", f.hcu().Status.Phase)
	}

	// Complete rollout
	completeConfigWorker(f, "pool-0", "new-hash")
	f.until(upgradev1alpha1.PhaseCompleted)
}

// EC-6: IDMS Rollout waits for CPO core ConfigMap materialization before releasing workers.
func TestIDMSRolloutWaitsForCPOCoreConfigMapMaterialization(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	f.publish(hcu)

	// Baseline without IDMS completes
	f.until(upgradev1alpha1.PhaseCompleted)

	// Day-2 update with IDMS
	hcu = f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{
		{Source: "docker.io/library", Mirrors: []string{"mirror.example.com/library"}},
	}
	f.publish(hcu)
	f.step() // Completed -> Preflight
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("phase = %s, want PreflightChecks", f.hcu().Status.Phase)
	}
	f.step() // Preflight locks workers -> PendingSchedule
	f.step() // PendingSchedule -> UpgradingCP
	f.step() // UpgradingCP patches HostedCluster -> VerifyingCP

	if f.hcu().Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("phase = %s, want VerifyingControlPlane, msg=%s", f.hcu().Status.Phase, f.hcu().Status.Message)
	}

	// The upstream core ConfigMap must exist with the desired mirror payload.
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("phase = %s, want VerifyingControlPlane while CPO CM missing", f.hcu().Status.Phase)
	}

	createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))

	f.step() // VerifyingCP -> UpgradingNodePools
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools {
		t.Fatalf("phase = %s, want UpgradingNodePools once CPO CM materialized, msg=%s", f.hcu().Status.Phase, f.hcu().Status.Message)
	}
}

// EC-12: Combined EUS 2-minor release upgrade + IDMS + NodeConfig executes single worker actuation.
func TestCombinedEUSReleaseIDMSAndNodeConfigSingleWorkerRollout(t *testing.T) {
	cmV2 := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))

	f := newUpgradeFlow(t, true, "Replace", 1, 1)
	createCM(f, cmV2)

	hcu := f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{
		{Source: "docker.io/library", Mirrors: []string{"mirror.example.com/library"}},
	}
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v2"}}},
	}
	f.publish(hcu)

	// Step through intermediate CP hop (4.20 -> 4.21)
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	if f.hcu().Status.ControlPlaneStatus.Step != "Intermediate" {
		t.Fatalf("step = %s, want Intermediate", f.hcu().Status.ControlPlaneStatus.Step)
	}

	// Verify worker pool was locked and NOT actuated during intermediate hop
	np := f.object("NodePool", "pool-0")
	img, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	if img != regressionImage("4.20.0") || np.GetAnnotations()[workerLockOwner] == "" {
		t.Fatalf("worker prematurely actuated during intermediate hop: img=%s, owner=%s", img, np.GetAnnotations()[workerLockOwner])
	}

	createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))

	// Complete intermediate CP and advance to target CP hop (4.21 -> 4.22)
	f.publish(f.completeCP())
	f.step()
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	if f.hcu().Status.ControlPlaneStatus.Step != "Target" {
		t.Fatalf("step = %s, want Target", f.hcu().Status.ControlPlaneStatus.Step)
	}

	// Complete target CP
	f.publish(f.completeCP())
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)

	// Workers actuated: verify single atomic write with target release + target config + unpause
	f.step() // actuation
	np = f.object("NodePool", "pool-0")
	img, _, _ = unstructured.NestedString(np.Object, "spec", "release", "image")
	pause, _, _ := unstructured.NestedString(np.Object, "spec", "pausedUntil")
	cfgRefs := extractLocalRefs(np, "spec", "config")

	if img != regressionImage("4.22.0") {
		t.Fatalf("worker release = %s, want 4.22.0", img)
	}
	if pause != "" || np.GetAnnotations()[workerLockOwner] != "" {
		t.Fatalf("worker lock should be restored upon actuation: pause=%q, owner=%q", pause, np.GetAnnotations()[workerLockOwner])
	}
	if len(cfgRefs) != 1 || cfgRefs[0].Name != "kc-v2" {
		t.Fatalf("worker config = %v, want [kc-v2]", cfgRefs)
	}

	// Complete worker rollout
	f.completeWorker("pool-0")
	f.until(upgradev1alpha1.PhaseCompleted)
}
