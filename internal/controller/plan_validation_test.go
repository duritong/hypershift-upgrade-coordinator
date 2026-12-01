package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPlanValidationPrecedesControlPlaneStart(t *testing.T) {
	for _, defect := range []string{"unknown group", "duplicate groups", "zero concurrency"} {
		t.Run(defect, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhasePendingSchedule)
			np := regressionNP("workers", "")
			switch defect {
			case "unknown group":
				np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "unknown"})
			case "duplicate groups":
				hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "infra"}, {Name: "infra"}}
			case "zero concurrency":
				hcu.Spec.RolloutPolicy = &upgradev1alpha1.RolloutPolicySpec{}
			}
			c := &regressionClient{objects: []client.Object{hcu, regressionHC("4.20.0"), np}}
			got := reconcileRegression(t, c)
			if got.Status.Phase != upgradev1alpha1.PhaseBlocked || c.writes != 0 {
				t.Fatalf("invalid plan advanced: %+v writes=%d", got.Status, c.writes)
			}
		})
	}
}

func testImmutableConfigMap(name, namespace, dataKey, content string) *corev1.ConfigMap {
	immutable := true
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       types.UID(name + "-uid"),
		},
		Immutable: &immutable,
		Data: map[string]string{
			dataKey: content,
		},
	}
}

func testMutableConfigMap(name, namespace, dataKey, content string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       types.UID(name + "-uid"),
		},
		Data: map[string]string{
			dataKey: content,
		},
	}
}

func TestPlanValidationConfigMapsAndPools(t *testing.T) {
	validKubelet := `apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
	name: test-kc
spec:
	kubeletConfig:
		evictionHard:
			memory.available: "200Mi"`
	validKubelet = strings.ReplaceAll(validKubelet, "\t", "  ")

	itmsConfig := `apiVersion: config.openshift.io/v1
kind: ImageTagMirrorSet
metadata:
  name: test-itms`

	t.Run("mutable configmap is accepted", func(t *testing.T) {
		hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
		np := regressionNP("workers", "")
		cm := testMutableConfigMap("valid-cm", "clusters", "config", validKubelet)
		hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
			{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "valid-cm"}}},
		}
		r := &HostedClusterUpgradeReconciler{
			Client:    &regressionClient{objects: []client.Object{hcu, regressionHC("4.20.0"), np, cm}},
			APIReader: &regressionClient{objects: []client.Object{hcu, regressionHC("4.20.0"), np, cm}},
		}
		if err := r.validateUpgradePlan(context.Background(), hcu, regressionHC("4.20.0")); err != nil {
			t.Fatalf("mutable source ConfigMap was unexpectedly rejected: %v", err)
		}
	})

	for _, defect := range []string{"missing configmap", "terminating configmap", "missing data key", "unsupported itms", "unknown pool in nodePoolConfigs"} {
		t.Run(defect, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			np := regressionNP("workers", "")
			cm := testMutableConfigMap("valid-cm", "clusters", "config", validKubelet)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
				{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "valid-cm"}}},
			}
			objects := []client.Object{hcu, regressionHC("4.20.0"), np, cm}
			switch defect {
			case "missing configmap":
				objects = []client.Object{hcu, regressionHC("4.20.0"), np}
			case "terminating configmap":
				now := metav1.NewTime(time.Now())
				cm.DeletionTimestamp = &now
			case "missing data key":
				delete(cm.Data, "config")
			case "unsupported itms":
				cm.Data["config"] = itmsConfig
			case "unknown pool in nodePoolConfigs":
				hcu.Spec.NodePoolConfigs = []upgradev1alpha1.NodePoolConfigSpec{
					{Name: "nonexistent-pool", Config: &[]corev1.LocalObjectReference{{Name: "valid-cm"}}},
				}
			}
			c := &regressionClient{objects: objects}
			got := reconcileRegression(t, c)
			if got.Status.Phase != upgradev1alpha1.PhaseBlocked {
				t.Fatalf("defect %q advanced past preflight: %+v", defect, got.Status)
			}
		})
	}
}

func TestComputePlanHashDeterministicAndDetectsChanges(t *testing.T) {
	spec := upgradev1alpha1.HostedClusterUpgradeSpec{
		TargetReleaseImage: "quay.io/ocp:4.21.0-x86_64@sha256:" + strings.Repeat("a", 64),
		NodePoolGroups: []upgradev1alpha1.NodePoolGroupSpec{
			{Name: "infra", Config: &[]corev1.LocalObjectReference{{Name: "mc-1"}}},
			{Name: "default"},
		},
	}
	digests := map[string]string{"mc-1": "digest-1"}
	hash1 := upgradev1alpha1.ComputePlanHash(spec, digests)
	hash2 := upgradev1alpha1.ComputePlanHash(spec, digests)
	if hash1 != hash2 || hash1 == "" {
		t.Fatalf("plan hash not deterministic: %q vs %q", hash1, hash2)
	}

	// Change digest (content of ConfigMap changed)
	digestsChanged := map[string]string{"mc-1": "digest-2"}
	if hashChanged := upgradev1alpha1.ComputePlanHash(spec, digestsChanged); hashChanged == hash1 {
		t.Fatal("plan hash failed to detect ConfigMap content digest change")
	}

	// Change IDMS
	specWithIDMS := *spec.DeepCopy()
	specWithIDMS.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{
		{Source: "registry.example.com", Mirrors: []string{"mirror.example.com"}},
	}
	if hashIDMS := upgradev1alpha1.ComputePlanHash(specWithIDMS, digests); hashIDMS == hash1 {
		t.Fatal("plan hash failed to detect IDMS change")
	}
}

func TestConfigSnapshotLifecycleAndDeletionPreservation(t *testing.T) {
	cmV1 := testMutableConfigMap("cm-v1", "clusters", "config", validKubeletPayload("cm-v1", "200Mi"))
	cmV2 := testMutableConfigMap("cm-v2", "clusters", "config", validKubeletPayload("cm-v2", "300Mi"))
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "cm-v1"}}},
	}
	np := regressionNP("workers", "")
	c := configSnapshotClient(t, hcu, interceptor.Funcs{}, np, cmV1, cmV2)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	ctx := context.Background()
	key := client.ObjectKeyFromObject(hcu)
	owner := hcu.Namespace + "/" + hcu.Name
	snapV1 := snapshotName(hcu.Name, cmV1, false)
	snapV2 := snapshotName(hcu.Name, cmV2, false)

	// 1. Initial snapshot materialization
	if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, snapV1, owner, "cm-v1", true)
	hcu = readManagedInventory(t, c, key, snapV1)

	// 2. Plan changes to cm-v2 while live pool still mounts snapV1: both stay in ManagedConfigMaps, even if allConverged=true!
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "cm-v2"}}
	if err := c.Update(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(np), np); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": snapV1}}, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, np); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, snapV1, owner, "cm-v1", true)
	assertSnapshotExists(t, c, hcu.Namespace, snapV2, owner, "cm-v2", true)

	// 3. Once live pool moves to snapV2, GC deletes snapV1 and keeps snapV2!
	if err := unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": snapV2}}, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, np); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, hcu); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, snapV1, owner, "cm-v1", false)
	assertSnapshotExists(t, c, hcu.Namespace, snapV2, owner, "cm-v2", true)
	hcu = readManagedInventory(t, c, key, snapV2)

	// 4. HCU deletion MUST preserve snapV2 while np still mounts it!
	if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, snapV2, owner, "cm-v2", true)
}

type forbidListReader struct {
	client.Reader
}

func (r forbidListReader) List(_ context.Context, _ client.ObjectList, _ ...client.ListOption) error {
	return fmt.Errorf("unexpected uncached APIReader.List call")
}

func TestValidateUpgradePlanUsesIndexedNodePoolCache(t *testing.T) {
	validKubelet := `apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
  name: test-kc
spec:
  kubeletConfig:
    evictionHard:
      memory.available: "200Mi"`
	cm := testImmutableConfigMap("cm-valid", "clusters", "config", validKubelet)
	hcu, hc := regressionHCU(upgradev1alpha1.PhasePreflightChecks), regressionHC("4.20.0")
	np := regressionNP("workers", "")
	hcu.Spec.NodePoolConfigs = []upgradev1alpha1.NodePoolConfigSpec{{
		Name:   "workers",
		Config: &[]corev1.LocalObjectReference{{Name: "cm-valid"}},
	}}
	base := &regressionClient{objects: []client.Object{hcu, hc, np, cm}}
	indexed := &indexedPoolClient{regressionClient: base}
	r := &HostedClusterUpgradeReconciler{
		Client:    indexed,
		APIReader: forbidListReader{Reader: base},
	}
	if err := r.validateUpgradePlan(context.Background(), hcu, hc); err != nil {
		t.Fatalf("expected indexed NodePool lookup without APIReader.List, got: %v", err)
	}
}

func TestHCUDeletionPreservesActiveSnapshotAndDeletesUnusedSnapshot(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cmActive := testMutableConfigMap("kc-active", "clusters", "config", validKubeletPayload("kc-active", "250Mi"))
	cmUnused := testMutableConfigMap("kc-unused", "clusters", "config", validKubeletPayload("kc-unused", "350Mi"))
	createCM(f, cmActive)
	createCM(f, cmUnused)
	snapActive := snapshotName("example", cmActive, false)
	snapUnused := snapshotName("example", cmUnused, false)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "kc-active"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "kc-active-hash")
	f.until(upgradev1alpha1.PhaseCompleted)

	// Start a change to kc-unused so snapUnused is materialized, then delete HCU before pool-0 switches!
	future := metav1.NewTime(f.clock.Now().Add(time.Hour))
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].StartAt = &future
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-unused"}}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)

	assertSnapshotExists(t, f.c, "clusters", snapActive, "clusters/example", "kc-active", true)
	assertSnapshotExists(t, f.c, "clusters", snapUnused, "clusters/example", "kc-unused", true)

	// Delete HCU: snapUnused MUST be deleted, while snapActive (mounted on pool-0) MUST survive!
	hcu = f.hcu()
	now := metav1.NewTime(f.clock.Now())
	hcu.DeletionTimestamp = &now
	f.publish(hcu)
	f.step()

	if len(f.hcu().Finalizers) != 0 {
		t.Fatalf("expected HCU finalizers cleared on delete, got: %v", f.hcu().Finalizers)
	}
	assertSnapshotExists(t, f.c, "clusters", snapActive, "clusters/example", "kc-active", true)
	assertSnapshotExists(t, f.c, "clusters", snapUnused, "clusters/example", "kc-unused", false)
}

func TestCompletedUpgradeTerminatingSourceConfigMapTransitionsToBlocked(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testMutableConfigMap("corp-kc", "clusters", "config", validKubeletPayload("corp-kc", "250Mi"))
	createCM(f, cm)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "corp-kc"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "corp-kc-hash")
	f.until(upgradev1alpha1.PhaseCompleted)

	// Mark referenced source ConfigMap terminating while HCU is PhaseCompleted:
	// Reconcile must transition cleanly to PhaseBlocked instead of returning an unhandled error from case PhaseCompleted!
	now := metav1.NewTime(f.clock.Now())
	cm.DeletionTimestamp = &now
	cm.Finalizers = []string{"example.com/external-hold"}
	f.publish(cm)

	f.step()
	got := f.hcu()
	if got.Status.Phase != upgradev1alpha1.PhaseBlocked || got.Status.PhaseBeforeBlock != upgradev1alpha1.PhaseCompleted {
		t.Fatalf("terminating source ConfigMap on Completed upgrade did not enter PhaseBlocked (PhaseBeforeBlock=Completed): %+v", got.Status)
	}
	if !strings.Contains(got.Status.Message, "terminating") {
		t.Fatalf("status message = %q, want terminating ConfigMap detail", got.Status.Message)
	}

	// Clearing termination recovers cleanly back to PhaseCompleted.
	cm.DeletionTimestamp = nil
	cm.Finalizers = nil
	f.publish(cm)
	f.step()
	if f.hcu().Status.Phase != upgradev1alpha1.PhaseCompleted {
		t.Fatalf("phase after clearing termination = %s, want Completed", f.hcu().Status.Phase)
	}
}
