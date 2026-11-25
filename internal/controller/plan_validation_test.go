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

func TestPlanValidationConfigMapsAndPools(t *testing.T) {
	validKubelet := `apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
  name: test-kc
spec:
  kubeletConfig:
    evictionHard:
      memory.available: "200Mi"`

	itmsConfig := `apiVersion: config.openshift.io/v1
kind: ImageTagMirrorSet
metadata:
  name: test-itms`

	for _, defect := range []string{"missing configmap", "mutable configmap", "terminating configmap", "missing data key", "unsupported itms", "unknown pool in nodePoolConfigs"} {
		t.Run(defect, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			np := regressionNP("workers", "")
			cm := testImmutableConfigMap("valid-cm", "clusters", "config", validKubelet)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
				{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "valid-cm"}}},
			}
			objects := []client.Object{hcu, regressionHC("4.20.0"), np, cm}
			switch defect {
			case "missing configmap":
				objects = []client.Object{hcu, regressionHC("4.20.0"), np}
			case "mutable configmap":
				cm.Immutable = nil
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

func TestConfigInUseFinalizerLifecycle(t *testing.T) {
	validKubelet := `apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
  name: test-kc
spec:
  kubeletConfig:
    evictionHard:
      memory.available: "200Mi"`
	cmV1 := testImmutableConfigMap("cm-v1", "clusters", "config", validKubelet)
	cmV2 := testImmutableConfigMap("cm-v2", "clusters", "config", validKubelet)
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "cm-v1"}}},
	}
	np := regressionNP("workers", "")
	c := configProtectionClient(t, hcu, interceptor.Funcs{}, np, cmV1, cmV2)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	ctx := context.Background()
	key := client.ObjectKeyFromObject(hcu)
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)

	// Initial protection is durable before any ConfigMap receives a finalizer.
	if err := r.reconcileConfigProtection(ctx, hcu, false); err != nil {
		t.Fatal(err)
	}
	assertConfigProtection(t, c, cmV1, fin, true)
	hcu = readProtectionInventory(t, c, key, "cm-v1")

	// A changed plan still protects the old ConfigMap while a live pool uses it.
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "cm-v2"}}
	if err := c.Update(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(np), np); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "cm-v1"}}, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, np); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileConfigProtection(ctx, hcu, false); err != nil {
		t.Fatal(err)
	}
	assertConfigProtection(t, c, cmV1, fin, true)
	assertConfigProtection(t, c, cmV2, fin, true)
	hcu = readProtectionInventory(t, c, key, "cm-v1", "cm-v2")

	// Releasing the outgoing ConfigMap also updates the durable inventory.
	if err := unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "cm-v2"}}, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, np); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileConfigProtection(ctx, hcu, true); err != nil {
		t.Fatal(err)
	}
	assertConfigProtection(t, c, cmV1, fin, false)
	assertConfigProtection(t, c, cmV2, fin, true)
	hcu = readProtectionInventory(t, c, key, "cm-v2")

	if err := r.cleanupAllConfigProtection(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	assertConfigProtection(t, c, cmV2, fin, false)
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

func TestCompletedUpgradeStaysHealthyWhenProtectedConfigMapIsTerminating(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testImmutableConfigMap("kc-active", "clusters", "config", validKubeletPayload("kc-active", "250Mi"))
	createCM(f, cm)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-active"}}, "spec", "config")
	f.publish(np)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "kc-active"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// External delete sets DeletionTimestamp while HUC's in-use finalizer keeps kc-active alive.
	storedCM := &corev1.ConfigMap{}
	f.get(storedCM, "clusters", "kc-active")
	now := metav1.NewTime(f.clock.Now())
	storedCM.DeletionTimestamp = &now
	f.publish(storedCM)

	// Reconcile (including a schedule update) must stay Completed, NOT flip to Blocked!
	hcu = f.hcu()
	future := metav1.NewTime(f.clock.Now().Add(time.Hour))
	hcu.Spec.NodePoolGroups[0].StartAt = &future
	f.publish(hcu)
	f.step()

	if f.hcu().Status.Phase != upgradev1alpha1.PhaseCompleted {
		t.Fatalf("PhaseCompleted flipped to %s (%s) when protected ConfigMap had DeletionTimestamp", f.hcu().Status.Phase, f.hcu().Status.Message)
	}
}
