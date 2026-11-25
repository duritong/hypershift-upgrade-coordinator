package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type failingConfigMutationClient struct {
	client.Client
	failPatch bool
	failHC    bool
}

func (c *failingConfigMutationClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok && c.failPatch {
		return errors.New("injected ConfigMap patch failure")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}
func (c *failingConfigMutationClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GetKind() == "HostedCluster" && c.failHC {
		return errors.New("injected HostedCluster write failure")
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestConfigProtectionErrorsBlockActuationAndCompletion(t *testing.T) {
	for _, action := range []string{"attach", "remove"} {
		t.Run(action, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			cm := testImmutableConfigMap("config", "clusters", "config", validKubeletPayload("config", "300Mi"))
			if action == "attach" {
				hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "config"}}}}
			} else {
				hcu.Status.ProtectedConfigMaps = []string{cm.Name}
				cm.Finalizers = []string{configInUseFinalizer(hcu.Namespace, hcu.Name)}
			}
			createCM(f, cm)
			f.publish(hcu)
			if action == "remove" {
				f.until(upgradev1alpha1.PhaseUpgradingNodePools)
			}
			failing := &failingConfigMutationClient{Client: f.c, failPatch: true}
			f.r.Client = failing
			f.step()
			got := f.hcu()
			if got.Status.Phase != upgradev1alpha1.PhaseBlocked || got.Status.CompletedPlanHash != "" {
				t.Fatalf("protection error certified completion: %+v", got.Status)
			}
			if refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs) != 0 {
				t.Fatalf("actuated despite failed protection: %v", refs)
			}
			if len(got.Status.ProtectedConfigMaps) != 1 {
				t.Fatalf("lost retry inventory: %+v", got.Status)
			}
			failing.failPatch = false
			if action == "attach" {
				f.until(upgradev1alpha1.PhaseUpgradingNodePools)
				f.step()
				completeConfigWorker(f, "pool-0", "configured")
				f.until(upgradev1alpha1.PhaseCompleted)
			} else {
				f.until(upgradev1alpha1.PhaseCompleted)
			}
			if action == "remove" && len(f.hcu().Status.ProtectedConfigMaps) != 0 {
				t.Fatal("cleanup did not retry")
			}
		})
	}
}

func TestMirrorBaselineSurvivesFailedHostedClusterWrite(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)
	hcu = f.hcu()
	hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{{Source: "registry.example.com/source", Mirrors: []string{"registry.example.com/new"}}}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingControlPlane)
	f.r.Client = &failingConfigMutationClient{Client: f.c, failHC: true}
	_, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(hcu)})
	if err == nil {
		t.Fatal("expected failed HostedCluster write")
	}
	persisted := f.hcu()
	if len(persisted.Status.NodePoolStatuses) != 1 || !persisted.Status.NodePoolStatuses[0].ConfigRollout || persisted.Status.NodePoolStatuses[0].BaselineRolloutConfig == "" {
		t.Fatalf("baseline not durable before HC mutation: %+v", persisted.Status)
	}
	if hcImageContentSourcesMatch(f.object("HostedCluster", "example"), hcu.Spec.ControlPlane.ImageContentSources) {
		t.Fatal("failed HC write unexpectedly applied mirrors")
	}
	f.r.Client = f.c
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	if f.hcu().Status.NodePoolStatuses[0].BaselineRolloutConfig != persisted.Status.NodePoolStatuses[0].BaselineRolloutConfig {
		t.Fatal("retry replaced pre-rollout proof")
	}
}

func TestUnmanagedBrownfieldConfigMapsAreNotFinalized(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	brownfieldCM := testImmutableConfigMap("user-owned-cm", "clusters", "config", validKubeletPayload("user-owned-cm", "250Mi"))
	managedTuning := testImmutableConfigMap("managed-tuned", "clusters", "tuning", "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers\n")
	createCM(f, brownfieldCM)
	createCM(f, managedTuning)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "user-owned-cm"}}, "spec", "config")
	f.publish(np)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	// Config is nil (unmanaged); only TuningConfig is managed.
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:         "default",
		Config:       nil,
		TuningConfig: &[]corev1.LocalObjectReference{{Name: "managed-tuned"}},
	}}
	f.publish(hcu)

	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()

	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	gotBrownfield := &corev1.ConfigMap{}
	f.get(gotBrownfield, "clusters", "user-owned-cm")
	if controllerutil.ContainsFinalizer(gotBrownfield, fin) {
		t.Fatal("unmanaged brownfield ConfigMap must not receive HUC in-use finalizer")
	}
	gotManaged := &corev1.ConfigMap{}
	f.get(gotManaged, "clusters", "managed-tuned")
	if !controllerutil.ContainsFinalizer(gotManaged, fin) {
		t.Fatal("HUC-managed tuning ConfigMap must receive HUC in-use finalizer")
	}

	// Tuned sysctl-only change converges without changing workerCurrentRolloutConfig!
	completeConfigWorker(f, "pool-0", "config-4.20.0")
	np = f.object("NodePool", "pool-0")
	annos := np.GetAnnotations()
	annos[workerCurrentRolloutConfig] = "rollout-4.20.0" // unchanged rollout hash!
	np.SetAnnotations(annos)
	f.publish(np)

	f.until(upgradev1alpha1.PhaseCompleted)
}

func TestConfigProtectionAttachesBeforeControlPlanePhase(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	cmOld := testImmutableConfigMap("kc-old", "clusters", "config", validKubeletPayload("kc-old", "200Mi"))
	cmNew := testImmutableConfigMap("kc-new", "clusters", "config", validKubeletPayload("kc-new", "300Mi"))
	createCM(f, cmOld)
	createCM(f, cmNew)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-old"}}, "spec", "config")
	f.publish(np)

	future := metav1.NewTime(f.clock.Now().Add(2 * time.Hour))
	hcu := f.hcu()
	hcu.Spec.ControlPlane.StartAt = &future
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "kc-new"}},
	}}
	f.publish(hcu)

	f.until(upgradev1alpha1.PhasePendingSchedule)
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	for _, name := range []string{"kc-old", "kc-new"} {
		got := &corev1.ConfigMap{}
		f.get(got, "clusters", name)
		if !controllerutil.ContainsFinalizer(got, fin) {
			t.Fatalf("ConfigMap %q was left unprotected during PendingSchedule before CP rollout", name)
		}
	}
}

func TestNewNodePoolOnCompletedClusterReceivesManagedConfig(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testImmutableConfigMap("group-kc", "clusters", "config", validKubeletPayload("group-kc", "300Mi"))
	createCM(f, cm)

	np0 := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np0.Object, []interface{}{map[string]interface{}{"name": "group-kc"}}, "spec", "config")
	f.publish(np0)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "group-kc"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// Add a new NodePool at 4.20.0 missing group-kc while HCU is Completed.
	np1 := regressionNP("pool-1", "")
	np1.SetGeneration(1)
	ms1 := flowReadyWorker(np1, regressionImage("4.20.0"), "InPlace")
	_ = f.c.Create(context.Background(), np1)
	_ = f.c.Create(context.Background(), ms1)

	f.step()
	if f.hcu().Status.Phase == upgradev1alpha1.PhaseCompleted {
		t.Fatal("Completed cluster ignored newly added NodePool missing group-managed config")
	}
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	refs := extractLocalRefs(f.object("NodePool", "pool-1"), "spec", "config")
	if len(refs) != 1 || refs[0].Name != "group-kc" {
		t.Fatalf("new NodePool did not receive managed config: %v", refs)
	}
	completeConfigWorker(f, "pool-1", "group-kc-applied")
	f.until(upgradev1alpha1.PhaseCompleted)
}

func TestRevertNodePoolConfigMidFlightDoesNotDeadlock(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cmV1 := testImmutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	createCM(f, cmV1)
	createCM(f, cmV2)

	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kc-v1"}}, "spec", "config")
	f.publish(np)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseCompleted)

	// Start rollout to kc-v2 (pool stays at rollout-4.20.0 while blocked/in-flight)
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // actuates kc-v2 on pool-0

	// Operator reverts spec back to kc-v1 while pool-0 is still on rollout-4.20.0
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v1"}}
	f.publish(hcu)
	f.step() // actuates revert to kc-v1 on pool-0

	// HyperShift reconciles new generation at the original config/rollout hash (rollout-4.20.0)
	completeConfigWorker(f, "pool-0", "4.20.0")
	np = f.object("NodePool", "pool-0")
	annos := np.GetAnnotations()
	annos[workerCurrentConfig] = "config-4.20.0"
	annos[workerCurrentRolloutConfig] = "rollout-4.20.0"
	np.SetAnnotations(annos)
	f.publish(np)
	ms := &unstructured.Unstructured{}
	ms.SetGroupVersionKind(gvkMachineSet)
	f.get(ms, "clusters-example", "pool-0")
	_ = unstructured.SetNestedField(ms.Object, "user-data-pool-0-config-4.20.0", "spec", "template", "spec", "bootstrap", "dataSecretName")
	msAnnos := ms.GetAnnotations()
	msAnnos[workerCurrentConfig] = "config-4.20.0"
	msAnnos[workerTargetConfig] = "config-4.20.0"
	ms.SetAnnotations(msAnnos)
	f.publish(ms)

	f.until(upgradev1alpha1.PhaseCompleted)
}

type failPostActuationStatusClient struct {
	client.Client
	npUpdated  bool
	failStatus bool
}

func (c *failPostActuationStatusClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GetKind() == "NodePool" {
		c.npUpdated = true
	}
	return c.Client.Update(ctx, obj, opts...)
}

type failPostActuationStatusWriter struct {
	client.SubResourceWriter
	parent *failPostActuationStatusClient
}

func (c *failPostActuationStatusClient) Status() client.SubResourceWriter {
	return failPostActuationStatusWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

func (w failPostActuationStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if w.parent.npUpdated && w.parent.failStatus {
		return errors.New("injected post-actuation status write failure")
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestInterruptedPostActuationStatusWriteRecognizesOwnRollout(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	createCM(f, cm)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v2"}}}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)

	wrapper := &failPostActuationStatusClient{Client: f.c, failStatus: true}
	f.r.Client = wrapper
	_, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(hcu)})
	if err == nil {
		t.Fatal("expected post-actuation status write error")
	}
	if !wrapper.npUpdated {
		t.Fatal("expected NodePool actuation before post-actuation status write failed")
	}

	// Restore client and reconcile again: pool-0 must be recognized as Upgrading (started), NOT Blocked externalWork!
	f.r.Client = f.c
	f.step()
	got := f.hcu()
	if len(got.Status.NodePoolStatuses) != 1 || got.Status.NodePoolStatuses[0].Phase != "Upgrading" || !got.Status.NodePoolStatuses[0].ConfigRollout {
		t.Fatalf("interrupted actuation misclassified as externalWork/Blocked: %+v", got.Status.NodePoolStatuses)
	}
}

func TestConfigProtectionBlocksMissingOrUnprotectedTerminatingSpecConfigMap(t *testing.T) {
	for _, mode := range []string{"missing", "terminating-foreign-finalizer"} {
		t.Run(mode, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
				Name:   "default",
				Config: &[]corev1.LocalObjectReference{{Name: "spec-cm"}},
			}}
			if mode == "terminating-foreign-finalizer" {
				cm := testImmutableConfigMap("spec-cm", "clusters", "config", validKubeletPayload("spec-cm", "250Mi"))
				now := metav1.NewTime(f.clock.Now())
				cm.DeletionTimestamp = &now
				cm.Finalizers = []string{configInUseFinalizer("clusters", "other-cluster")}
				createCM(f, cm)
			}
			if err := f.r.reconcileConfigProtection(context.Background(), hcu, false); err == nil {
				t.Fatalf("expected reconcileConfigProtection error for %s spec ConfigMap, got nil", mode)
			}
		})
	}
}
