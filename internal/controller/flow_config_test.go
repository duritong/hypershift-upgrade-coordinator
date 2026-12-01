package controller

import (
	"context"
	"fmt"
	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"testing"
	"time"
)

func createCM(f *upgradeFlow, cm *corev1.ConfigMap) {
	_ = f.c.Create(context.Background(), cm)
}

func snapshotName(clusterName string, cm *corev1.ConfigMap, isTuning bool) string {
	return upgradev1alpha1.SnapshotConfigMapName(clusterName, cm.Name, isTuning, upgradev1alpha1.ConfigMapContentDigest(cm))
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

// EC-1: Day-1 Bootstrap with configs (installing cluster performs zero mutations and zero snapshot writes).
func TestDay1BootstrapWithConfigs(t *testing.T) {
	cm := testMutableConfigMap("initial-kc", "clusters", "config", validKubeletPayload("initial-kc", "200Mi"))
	wantSnap := snapshotName("example", cm, false)
	f := newUpgradeFlow(t, false, "Replace", 2, 1)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "initial-kc"}}},
	}
	f.publish(hcu)
	createCM(f, cm)

	for _, name := range []string{"pool-0", "pool-1"} {
		np := f.object("NodePool", name)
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
	f.step() // Stay in Installing
	if f.c.writes != writesBefore {
		t.Fatalf("mutations made during installation: %d", f.c.writes-writesBefore)
	}
	if len(f.hcu().Status.ManagedConfigMaps) != 0 {
		t.Fatalf("snapshots recorded during installation: %v", f.hcu().Status.ManagedConfigMaps)
	}
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "clusters", Name: wantSnap}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("snapshot ConfigMap created during initial installation: %v", err)
	}

	// 2. Installation completes -> HUC materializes snapshot and rolls out sequentially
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

	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	assertSnapshotExists(t, f.c, "clusters", wantSnap, "clusters/example", "initial-kc", true)
	f.step() // actuates pool-0
	np0 := f.object("NodePool", "pool-0")
	if refs0 := extractLocalRefs(np0, "spec", "config"); len(refs0) != 1 || refs0[0].Name != wantSnap {
		t.Fatalf("pool-0 spec.config = %v, want [%s]", refs0, wantSnap)
	}
	if np0.GetAnnotations()[workerLockOwner] != "" {
		t.Fatalf("pool-0 remained locked after actuation: %q", np0.GetAnnotations()[workerLockOwner])
	}
	np1 := f.object("NodePool", "pool-1")
	if refs1 := extractLocalRefs(np1, "spec", "config"); len(refs1) != 1 || refs1[0].Name != "initial-kc" {
		t.Fatalf("pool-1 spec.config = %v, want [initial-kc] while waiting", refs1)
	}
	if np1.GetAnnotations()[workerLockOwner] == "" {
		t.Fatal("pool-1 lost workerLockOwner while waiting for concurrency")
	}
	completeConfigWorker(f, "pool-0", "day1-pool0")
	f.step() // completes pool-0, actuates pool-1
	completeConfigWorker(f, "pool-1", "day1-pool1")
	f.until(upgradev1alpha1.PhaseCompleted)
	if f.hcu().Status.CompletedPlanHash == "" {
		t.Fatal("expected completedPlanHash to be recorded on Day-1 completion")
	}
}

// EC-10: Same-version config rollout node counts (Nodes.Updated advances accurately and old snapshot GCs).
func TestConfigOnlyRolloutNodeCounts(t *testing.T) {
	cmV1 := testMutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testMutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	snapV1 := snapshotName("example", cmV1, false)
	snapV2 := snapshotName("example", cmV2, false)

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)

	// Complete initial baseline
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "v1-hash")
	f.until(upgradev1alpha1.PhaseCompleted)

	// Day-2 config change: update to kc-v2
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step() // completed -> preflight

	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("phase = %s, want PreflightChecks after plan change", f.hcu().Status.Phase)
	}

	f.step() // preflight materializes snapV2 -> upgrading nodepools
	f.step() // actuation happens

	np := f.object("NodePool", "pool-0")
	cfgRefs := extractLocalRefs(np, "spec", "config")
	if len(cfgRefs) != 1 || cfgRefs[0].Name != snapV2 {
		t.Fatalf("pool-0 spec.config = %v, want [%s]", cfgRefs, snapV2)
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
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "kc-v1", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "kc-v2", true)
}

// EC-13: Consecutive same-version config updates (Completed -> v2 -> Completed -> v3).
func TestConsecutiveSameVersionConfigRollouts(t *testing.T) {
	cmV1 := testMutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testMutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	cmV3 := testMutableConfigMap("kc-v3", "clusters", "config", validKubeletPayload("kc-v3", "400Mi"))
	snapV1 := snapshotName("example", cmV1, false)
	snapV2 := snapshotName("example", cmV2, false)
	snapV3 := snapshotName("example", cmV3, false)

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)
	createCM(f, cmV3)

	// Baseline v1
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "hash-v1")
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
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "kc-v1", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "kc-v2", true)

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
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "kc-v2", false)
	assertSnapshotExists(t, f.c, "clusters", snapV3, "clusters/example", "kc-v3", true)
}

func TestMutableSourceConfigMapInPlaceUpdateWakesCompletedAndGCsOldSnapshot(t *testing.T) {
	cm := testMutableConfigMap("corp-kc", "clusters", "config", validKubeletPayload("corp-kc", "200Mi"))
	snapV1 := snapshotName("example", cm, false)

	f := newUpgradeFlow(t, false, "InPlace", 2, 1)
	createCM(f, cm)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "corp-kc"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "v1-p0")
	f.step()
	completeConfigWorker(f, "pool-1", "v1-p1")
	f.until(upgradev1alpha1.PhaseCompleted)
	hashV1 := f.hcu().Status.CompletedPlanHash

	// Mutate mutable source ConfigMap in-place without changing HCU.Spec!
	cm.Data["config"] = validKubeletPayload("corp-kc", "450Mi")
	f.publish(cm)
	snapV2 := snapshotName("example", cm, false)
	if snapV1 == snapV2 {
		t.Fatal("in-place content mutation did not produce a distinct snapshot name")
	}

	f.step() // PhaseCompleted detects digest change -> PreflightChecks
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("phase = %s, want PreflightChecks on in-place source ConfigMap mutation", f.hcu().Status.Phase)
	}
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // actuates pool-0 to snapV2 while pool-1 still mounts snapV1!

	// Both snapshots MUST exist while pool-1 still mounts snapV1!
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "corp-kc", true)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "corp-kc", true)
	if refs0 := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs0) != 1 || refs0[0].Name != snapV2 {
		t.Fatalf("pool-0 spec.config = %v, want [%s]", refs0, snapV2)
	}
	if refs1 := extractLocalRefs(f.object("NodePool", "pool-1"), "spec", "config"); len(refs1) != 1 || refs1[0].Name != snapV1 {
		t.Fatalf("pool-1 spec.config = %v, want [%s] while waiting", refs1, snapV1)
	}

	completeConfigWorker(f, "pool-0", "v2-p0")
	f.step() // actuates pool-1 to snapV2
	completeConfigWorker(f, "pool-1", "v2-p1")
	f.until(upgradev1alpha1.PhaseCompleted)

	// Old snapshot is garbage-collected once all pools converge on snapV2!
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "corp-kc", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "corp-kc", true)
	if inv := f.hcu().Status.ManagedConfigMaps; len(inv) != 1 || inv[0] != snapV2 {
		t.Fatalf("managedConfigMaps = %v, want [%s]", inv, snapV2)
	}
	if f.hcu().Status.CompletedPlanHash == hashV1 {
		t.Fatal("completedPlanHash did not advance after in-place ConfigMap update")
	}
}

// EC-14: Group config with per-NodePool override.
func TestGroupConfigWithPerNodePoolOverride(t *testing.T) {
	cmGroup := testMutableConfigMap("group-kc", "clusters", "config", validKubeletPayload("group-kc", "200Mi"))
	cmOverride := testMutableConfigMap("pool0-kc", "clusters", "config", validKubeletPayload("pool0-kc", "500Mi"))
	snapGroup := snapshotName("example", cmGroup, false)
	snapOverride := snapshotName("example", cmOverride, false)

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

	if len(refs0) != 1 || refs0[0].Name != snapOverride {
		t.Fatalf("pool-0 config = %v, want override snapshot [%s]", refs0, snapOverride)
	}
	if len(refs1) != 1 || refs1[0].Name != snapGroup {
		t.Fatalf("pool-1 config = %v, want group snapshot [%s]", refs1, snapGroup)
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
	cmV1 := testMutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testMutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	snapV1 := snapshotName("example", cmV1, false)
	snapV2 := snapshotName("example", cmV2, false)

	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	createCM(f, cmV1)
	createCM(f, cmV2)

	// Baseline v1
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "v1-hash")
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
	// Superseded snapV1 must NOT be deleted while paused mid-rollout!
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "kc-v1", true)

	// Advance clock past expiration
	f.clock.Step(61 * time.Second)
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools {
		t.Fatalf("expected resume to UpgradingNodePools, got: %s", f.hcu().Status.Phase)
	}

	// Complete rollout
	completeConfigWorker(f, "pool-0", "new-hash")
	f.until(upgradev1alpha1.PhaseCompleted)
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "kc-v1", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "kc-v2", true)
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
	cmV2 := testMutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	snapV2 := snapshotName("example", cmV2, false)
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
	if len(cfgRefs) != 1 || cfgRefs[0].Name != snapV2 {
		t.Fatalf("worker config = %v, want [%s]", cfgRefs, snapV2)
	}

	// Complete worker rollout
	f.completeWorker("pool-0")
	f.until(upgradev1alpha1.PhaseCompleted)
}

func TestMidFlightInPlaceSourceConfigMapEditAcrossGroupsDoesNotDeadlock(t *testing.T) {
	cm := testMutableConfigMap("shared-kc", "clusters", "config", validKubeletPayload("shared-kc", "200Mi"))
	snapV1 := snapshotName("example", cm, false)

	f := newUpgradeFlow(t, false, "InPlace", 2, 1)
	createCM(f, cm)
	for i, grp := range []string{"az1", "az2"} {
		np := f.object("NodePool", fmt.Sprintf("pool-%d", i))
		np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": grp})
		f.publish(np)
	}

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "az1", Config: &[]corev1.LocalObjectReference{{Name: "shared-kc"}}},
		{Name: "az2", Config: &[]corev1.LocalObjectReference{{Name: "shared-kc"}}},
	}
	f.publish(hcu)

	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // az1 (pool-0) actuates snapV1
	completeConfigWorker(f, "pool-0", "v1-az1")
	f.step() // az1 completes snapV1; az2 (pool-1) starts snapV1

	got := f.hcu()
	if got.Status.NodePoolStatuses[0].Phase != "Completed" || got.Status.NodePoolStatuses[1].Phase != "Upgrading" || got.Status.NodePoolStatuses[1].StartTime == nil {
		t.Fatalf("unexpected status before mid-flight edit: %+v", got.Status.NodePoolStatuses)
	}

	// Mutate shared mutable source ConfigMap in place to v2 while az2 (pool-1) is actively rolling out v1!
	cm.Data["config"] = validKubeletPayload("shared-kc", "400Mi")
	f.publish(cm)
	snapV2 := snapshotName("example", cm, false)

	f.step()
	f.step() // multi-reconcile check while az2 is still mid-rollout on v1
	got = f.hcu()
	if got.Status.NodePoolStatuses[0].Phase != "WaitingForConcurrency" {
		t.Fatalf("az1 phase = %q, want WaitingForConcurrency while az2 finishes v1 (%+v)", got.Status.NodePoolStatuses[0].Phase, got.Status.NodePoolStatuses)
	}
	if got.Status.NodePoolStatuses[1].Phase != "Upgrading" || got.Status.NodePoolStatuses[1].StartTime == nil {
		t.Fatalf("az2 status = %+v, want Upgrading with non-nil StartTime while v1 rollout is active", got.Status.NodePoolStatuses[1])
	}
	if f.object("NodePool", "pool-0").GetAnnotations()[workerLockOwner] == "" {
		t.Fatal("az1 (pool-0) should be locked while waiting for az2 to finish v1")
	}
	if f.object("NodePool", "pool-1").GetAnnotations()[workerLockOwner] != "" {
		t.Fatal("az2 (pool-1) must not be locked while its v1 rollout is still running")
	}

	// Now az2 (pool-1) finishes v1 -> must immediately lock, clear StartTime, enter WaitingForGroup, and yield concurrency slot so az1 actuates v2!
	completeConfigWorker(f, "pool-1", "v1-az2")
	f.step()
	got = f.hcu()
	if got.Status.NodePoolStatuses[0].Phase != "Upgrading" || got.Status.NodePoolStatuses[0].StartTime == nil {
		t.Fatalf("az1 did not actuate v2 after az2 settled v1: %+v", got.Status.NodePoolStatuses[0])
	}
	if refs0 := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs0) != 1 || refs0[0].Name != snapV2 {
		t.Fatalf("az1 spec.config = %v, want [%s]", refs0, snapV2)
	}
	if got.Status.NodePoolStatuses[1].Phase != "WaitingForGroup" || got.Status.NodePoolStatuses[1].StartTime != nil || got.Status.NodePoolStatuses[1].ConfigRollout {
		t.Fatalf("az2 status = %+v, want WaitingForGroup with StartTime=nil and ConfigRollout=false", got.Status.NodePoolStatuses[1])
	}
	if f.object("NodePool", "pool-1").GetAnnotations()[workerLockOwner] == "" {
		t.Fatal("az2 (pool-1) was not coordinator-locked after settling v1")
	}

	// az1 completes v2 -> az2 actuates v2 -> az2 completes v2 -> snapV1 GC'd and PhaseCompleted reached!
	completeConfigWorker(f, "pool-0", "v2-az1")
	f.step()
	if refs1 := extractLocalRefs(f.object("NodePool", "pool-1"), "spec", "config"); len(refs1) != 1 || refs1[0].Name != snapV2 {
		t.Fatalf("az2 spec.config = %v, want [%s]", refs1, snapV2)
	}
	completeConfigWorker(f, "pool-1", "v2-az2")
	f.until(upgradev1alpha1.PhaseCompleted)

	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "shared-kc", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "shared-kc", true)
}

func TestPendingMirrorBaselineSurvivesSourceReplanAndRevert(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 2, 1)
	cm := testMutableConfigMap("shared-kc", "clusters", "config", validKubeletPayload("shared-kc", "200Mi"))
	createCM(f, cm)
	originalPayload := cm.Data["config"]
	originalSnapshot := snapshotName("example", cm, false)
	for i, group := range []string{"az1", "az2"} {
		np := f.object("NodePool", fmt.Sprintf("pool-%d", i))
		np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": group})
		f.publish(np)
	}
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	refs := []corev1.LocalObjectReference{{Name: cm.Name}}
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "az1", Config: &refs},
		{Name: "az2", Config: &refs},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "v1-az1")
	f.step()
	completeConfigWorker(f, "pool-1", "v1-az2")
	f.until(upgradev1alpha1.PhaseCompleted)

	hcu = f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{
		{Source: "docker.io/library", Mirrors: []string{"mirror.example.com/library"}},
	}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	createCM(f, renderedMirrorsConfigMap(*hcu.Spec.ControlPlane.ImageContentSources))
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "mirrors-az1")
	f.step()
	// Fresh readiness without a new hash does not prove the mirror rollout.
	completeConfigWorker(f, "pool-1", "v1-az2")
	baseline := f.hcu().Status.NodePoolStatuses[1].BaselineRolloutConfig
	if baseline != "rollout-v1-az2" {
		t.Fatalf("unexpected mirror baseline %q", baseline)
	}

	cm.Data["config"] = validKubeletPayload("shared-kc", "400Mi")
	f.publish(cm)
	f.step()
	queued := f.hcu().Status.NodePoolStatuses[1]
	if queued.Phase != "WaitingForGroup" || queued.StartTime != nil || !queued.ConfigRollout || queued.BaselineRolloutConfig != baseline {
		t.Fatalf("settled source replan lost pending mirror proof: %+v", queued)
	}
	if got := extractLocalRefs(f.object("NodePool", "pool-1"), "spec", "config"); len(got) != 1 || got[0].Name != originalSnapshot {
		t.Fatalf("queued pool unexpectedly actuated new source: %v", got)
	}

	// Revert while az2 is queued, before it can actuate the edited source.
	cm.Data["config"] = originalPayload
	f.publish(cm)
	completeConfigWorker(f, "pool-0", "v2-az1")
	f.step()
	completeConfigWorker(f, "pool-0", "reverted-az1")
	f.step()
	// Refresh pool-1 readiness on its unlocked generation while keeping the pre-mirror rollout hash.
	completeConfigWorker(f, "pool-1", "v1-az2")
	f.step()
	for range 2 {
		got := f.hcu()
		status := got.Status.NodePoolStatuses[1]
		if got.Status.Phase == upgradev1alpha1.PhaseCompleted || status.Phase != "Upgrading" || !status.ConfigRollout || status.BaselineRolloutConfig != baseline || status.Nodes.Updated != 0 {
			t.Fatalf("unchanged mirror hash certified or lost Upgrading state after source revert: %+v", got.Status)
		}
		if len(status.Blockers) == 0 || status.Blockers[0] != "Waiting for a new NodePool rollout configuration hash" {
			t.Fatalf("expected mirror rollout hash blocker on pool-1, got: %v", status.Blockers)
		}
		if current := f.object("NodePool", "pool-1").GetAnnotations()[workerCurrentRolloutConfig]; current != baseline {
			t.Fatalf("test unexpectedly advanced rollout hash to %q", current)
		}
		f.step()
	}
	completeConfigWorker(f, "pool-1", "mirrors-az2")
	f.until(upgradev1alpha1.PhaseCompleted)
}
