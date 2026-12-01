package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type failingConfigMutationClient struct {
	client.Client
	failCreate bool
	failDelete bool
	failHC     bool
}

func (c *failingConfigMutationClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok && c.failCreate {
		return errors.New("injected ConfigMap create failure")
	}
	return c.Client.Create(ctx, obj, opts...)
}
func (c *failingConfigMutationClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok && c.failDelete {
		return errors.New("injected ConfigMap delete failure")
	}
	return c.Client.Delete(ctx, obj, opts...)
}
func (c *failingConfigMutationClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GetKind() == "HostedCluster" && c.failHC {
		return errors.New("injected HostedCluster write failure")
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestConfigSnapshotErrorsBlockActuationAndCompletion(t *testing.T) {
	for _, action := range []string{"create", "delete"} {
		t.Run(action, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			cm := testMutableConfigMap("config", "clusters", "config", validKubeletPayload("config", "300Mi"))
			createCM(f, cm)
			wantSnap := snapshotName("example", cm, false)
			const staleSnapName = "example-stale-huc-0000000000"
			if action == "create" {
				hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "config"}}}}
			} else {
				immutable := true
				staleSnap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:        staleSnapName,
						Namespace:   "clusters",
						Labels:      map[string]string{configSnapshotLabel: "true"},
						Annotations: map[string]string{configSnapshotOwnerAnnotation: "clusters/example", configSnapshotSourceAnnotation: "stale"},
					},
					Immutable: &immutable,
					Data:      map[string]string{"config": cm.Data["config"]},
				}
				createCM(f, staleSnap)
				hcu.Status.ManagedConfigMaps = []string{staleSnap.Name}
			}
			f.publish(hcu)
			if action == "create" {
				f.until(upgradev1alpha1.PhasePreflightChecks)
			} else {
				f.until(upgradev1alpha1.PhaseUpgradingNodePools)
			}
			failing := &failingConfigMutationClient{
				Client:     f.c,
				failCreate: action == "create",
				failDelete: action == "delete",
			}
			f.r.Client = failing
			f.step()
			got := f.hcu()
			if got.Status.Phase != upgradev1alpha1.PhaseBlocked || got.Status.CompletedPlanHash != "" {
				t.Fatalf("snapshot error certified completion: %+v", got.Status)
			}
			if refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs) != 0 {
				t.Fatalf("actuated despite failed snapshot creation: %v", refs)
			}
			if len(got.Status.ManagedConfigMaps) != 1 {
				t.Fatalf("lost retry inventory: %+v", got.Status)
			}
			if action == "create" {
				assertSnapshotExists(t, f.c, "clusters", wantSnap, "clusters/example", "config", false)
			} else {
				assertSnapshotExists(t, f.c, "clusters", staleSnapName, "clusters/example", "stale", true)
			}
			failing.failCreate = false
			failing.failDelete = false
			if action == "create" {
				f.until(upgradev1alpha1.PhaseUpgradingNodePools)
				f.step()
				completeConfigWorker(f, "pool-0", "configured")
				f.until(upgradev1alpha1.PhaseCompleted)
				assertSnapshotExists(t, f.c, "clusters", wantSnap, "clusters/example", "config", true)
			} else {
				f.until(upgradev1alpha1.PhaseCompleted)
				assertSnapshotExists(t, f.c, "clusters", staleSnapName, "clusters/example", "stale", false)
			}
			if action == "delete" && len(f.hcu().Status.ManagedConfigMaps) != 0 {
				t.Fatal("snapshot GC did not retry")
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

func TestUnmanagedBrownfieldConfigMapsAreUntouched(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	brownfieldCM := testMutableConfigMap("user-owned-cm", "clusters", "config", validKubeletPayload("user-owned-cm", "250Mi"))
	managedTuning := testMutableConfigMap("managed-tuned", "clusters", "tuning", "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers\n")
	createCM(f, brownfieldCM)
	createCM(f, managedTuning)
	wantTuningSnap := snapshotName("example", managedTuning, true)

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

	gotBrownfield := &corev1.ConfigMap{}
	f.get(gotBrownfield, "clusters", "user-owned-cm")
	if len(gotBrownfield.Finalizers) != 0 {
		t.Fatalf("unmanaged brownfield ConfigMap must not be mutated: %v", gotBrownfield.Finalizers)
	}
	gotManagedSrc := &corev1.ConfigMap{}
	f.get(gotManagedSrc, "clusters", "managed-tuned")
	if len(gotManagedSrc.Finalizers) != 0 {
		t.Fatalf("source tuning ConfigMap must not receive finalizers: %v", gotManagedSrc.Finalizers)
	}
	gotSnap := &corev1.ConfigMap{}
	f.get(gotSnap, "clusters", wantTuningSnap)
	if gotSnap.Immutable == nil || !*gotSnap.Immutable || len(gotSnap.Data) != 1 || gotSnap.Data["tuning"] == "" {
		t.Fatalf("invalid tuning snapshot ConfigMap: %+v", gotSnap)
	}
	np = f.object("NodePool", "pool-0")
	if cfgRefs := extractLocalRefs(np, "spec", "config"); len(cfgRefs) != 1 || cfgRefs[0].Name != "user-owned-cm" {
		t.Fatalf("brownfield spec.config was overwritten: %v", cfgRefs)
	}
	if tuningRefs := extractLocalRefs(np, "spec", "tuningConfig"); len(tuningRefs) != 1 || tuningRefs[0].Name != wantTuningSnap {
		t.Fatalf("spec.tuningConfig = %v, want [%s]", tuningRefs, wantTuningSnap)
	}

	// Tuned sysctl-only change converges without changing workerCurrentRolloutConfig!
	completeConfigWorker(f, "pool-0", "config-4.20.0")
	np = f.object("NodePool", "pool-0")
	annos := np.GetAnnotations()
	annos[workerCurrentRolloutConfig] = "rollout-4.20.0" // unchanged rollout hash!
	np.SetAnnotations(annos)
	f.publish(np)

	f.until(upgradev1alpha1.PhaseCompleted)
	if got := f.hcu().Status.ManagedConfigMaps; len(got) != 1 || got[0] != wantTuningSnap {
		t.Fatalf("managedConfigMaps = %v, want [%s]", got, wantTuningSnap)
	}
}

func TestConfigSnapshotsMaterializeBeforeCPPhaseAndSkipWhilePaused(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	cmNew := testMutableConfigMap("kc-new", "clusters", "config", validKubeletPayload("kc-new", "300Mi"))
	createCM(f, cmNew)
	wantSnap := snapshotName("example", cmNew, false)

	immutable := true
	liveOwnedSnap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "example-kc-old-huc-1111111111",
			Namespace:   "clusters",
			Labels:      map[string]string{configSnapshotLabel: "true"},
			Annotations: map[string]string{configSnapshotOwnerAnnotation: "clusters/example", configSnapshotSourceAnnotation: "kc-old"},
		},
		Immutable: &immutable,
		Data:      map[string]string{"config": validKubeletPayload("kc-old", "200Mi")},
	}
	unlabelledLiveCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "unlabelled-live-cm",
			Namespace:   "clusters",
			Annotations: map[string]string{configSnapshotOwnerAnnotation: "clusters/example"},
		},
		Immutable: &immutable,
		Data:      map[string]string{"tuning": "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers\n"},
	}
	createCM(f, liveOwnedSnap)
	createCM(f, unlabelledLiveCM)
	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": liveOwnedSnap.Name}}, "spec", "config")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": unlabelledLiveCM.Name}}, "spec", "tuningConfig")
	conds, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	conds = append(conds, map[string]interface{}{
		"type":               "ValidTuningConfig",
		"status":             "True",
		"observedGeneration": np.GetGeneration(),
		"reason":             "AsExpected",
	})
	_ = unstructured.SetNestedSlice(np.Object, conds, "status", "conditions")
	f.publish(np)

	future := metav1.NewTime(f.clock.Now().Add(2 * time.Hour))
	paused := "true"
	hcu := f.hcu()
	hcu.Spec.PausedUntil = &paused
	hcu.Spec.ControlPlane.StartAt = &future
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "kc-new"}},
	}}
	f.publish(hcu)

	// While Paused, zero downstream writes or snapshots are materialized and ManagedConfigMaps stays empty!
	writesBefore := f.c.writes
	f.step()
	if f.c.writes != writesBefore {
		t.Fatalf("downstream writes occurred while paused: %d", f.c.writes-writesBefore)
	}
	if f.hcu().Status.Phase != upgradev1alpha1.PhasePaused || len(f.hcu().Status.ManagedConfigMaps) != 0 {
		t.Fatalf("unexpected state while paused: %+v", f.hcu().Status)
	}
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "clusters", Name: wantSnap}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("snapshot materialized while coordinator was paused: %v", err)
	}

	// Unpause: snapshot materializes and live HUC-owned snapshot is adopted in PreflightChecks before PendingSchedule / CP rollout!
	hcu = f.hcu()
	hcu.Spec.PausedUntil = nil
	f.publish(hcu)
	f.until(upgradev1alpha1.PhasePendingSchedule)
	assertSnapshotExists(t, f.c, "clusters", wantSnap, "clusters/example", "kc-new", true)
	wantInv := []string{liveOwnedSnap.Name, wantSnap}
	slices.Sort(wantInv)
	if inv := f.hcu().Status.ManagedConfigMaps; !slices.Equal(inv, wantInv) {
		t.Fatalf("managedConfigMaps = %v, want %v (must adopt labelled live snapshot and ignore unlabelled CM)", inv, wantInv)
	}
}

func TestNewNodePoolOnCompletedClusterReceivesManagedConfig(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testMutableConfigMap("group-kc", "clusters", "config", validKubeletPayload("group-kc", "300Mi"))
	createCM(f, cm)
	wantSnap := snapshotName("example", cm, false)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "group-kc"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "group-kc-initial")
	f.until(upgradev1alpha1.PhaseCompleted)

	// Add a new NodePool at 4.20.0 missing group-kc snapshot while HCU is Completed.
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
	if len(refs) != 1 || refs[0].Name != wantSnap {
		t.Fatalf("new NodePool did not receive managed snapshot config %q: %v", wantSnap, refs)
	}
	completeConfigWorker(f, "pool-1", "group-kc-applied")
	f.until(upgradev1alpha1.PhaseCompleted)
}

func TestRevertNodePoolConfigMidFlightDoesNotDeadlock(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cmV1 := testMutableConfigMap("kc-v1", "clusters", "config", validKubeletPayload("kc-v1", "200Mi"))
	cmV2 := testMutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	createCM(f, cmV1)
	createCM(f, cmV2)
	snapV1 := snapshotName("example", cmV1, false)
	snapV2 := snapshotName("example", cmV2, false)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "kc-v1"}}}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step()
	completeConfigWorker(f, "pool-0", "4.20.0")
	baseline := f.object("NodePool", "pool-0").GetAnnotations()
	f.until(upgradev1alpha1.PhaseCompleted)

	// Start rollout to kc-v2 (pool stays at rollout-4.20.0 while blocked/in-flight)
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v2"}}
	f.publish(hcu)
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // actuates snapV2 on pool-0
	if refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs) != 1 || refs[0].Name != snapV2 {
		t.Fatalf("expected snapV2 %q on pool-0, got %v", snapV2, refs)
	}

	// Operator reverts spec back to kc-v1 while pool-0 is still on rollout-4.20.0
	hcu = f.hcu()
	hcu.Spec.NodePoolGroups[0].Config = &[]corev1.LocalObjectReference{{Name: "kc-v1"}}
	f.publish(hcu)
	f.step() // actuates revert to snapV1 on pool-0
	if refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs) != 1 || refs[0].Name != snapV1 {
		t.Fatalf("expected reverted snapV1 %q on pool-0, got %v", snapV1, refs)
	}

	// HyperShift reconciles new generation at the original config/rollout hash (rollout-4.20.0)
	completeConfigWorker(f, "pool-0", "4.20.0")
	reverted := f.object("NodePool", "pool-0").GetAnnotations()
	if reverted[workerCurrentConfig] != baseline[workerCurrentConfig] || reverted[workerCurrentRolloutConfig] != baseline[workerCurrentRolloutConfig] {
		t.Fatalf("revert changed original worker hashes: baseline=%v reverted=%v", baseline, reverted)
	}

	f.until(upgradev1alpha1.PhaseCompleted)
	// Reverted snapV2 is automatically garbage-collected on completion!
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "clusters", Name: snapV2}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("superseded reverted snapshot %s was not garbage collected: %v", snapV2, err)
	}
	if inv := f.hcu().Status.ManagedConfigMaps; len(inv) != 1 || inv[0] != snapV1 {
		t.Fatalf("managedConfigMaps = %v, want [%s]", inv, snapV1)
	}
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

func TestConfigSnapshotBlocksMissingOrTerminatingSpecConfigMap(t *testing.T) {
	for _, mode := range []string{"missing", "terminating"} {
		t.Run(mode, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
				Name:   "default",
				Config: &[]corev1.LocalObjectReference{{Name: "spec-cm"}},
			}}
			if mode == "terminating" {
				cm := testMutableConfigMap("spec-cm", "clusters", "config", validKubeletPayload("spec-cm", "250Mi"))
				now := metav1.NewTime(f.clock.Now())
				cm.DeletionTimestamp = &now
				cm.Finalizers = []string{"example.com/hold"}
				createCM(f, cm)
			}
			if _, err := f.r.reconcileConfigSnapshots(context.Background(), hcu, false); err == nil {
				t.Fatalf("expected reconcileConfigSnapshots error for %s spec ConfigMap, got nil", mode)
			}
		})
	}
}

type midReconcileSourceMutatorClient struct {
	client.Client
	mutated               bool
	mutatedBeforeNPUpdate bool
	mutate                func()
	sourceName            string
	mutateOnMachineSet    bool
}

func (m *midReconcileSourceMutatorClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := m.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == m.sourceName && !m.mutated {
		m.mutated = true
		m.mutate()
	}
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == gvkMachineSet && m.mutateOnMachineSet && !m.mutated {
		m.mutated = true
		m.mutate()
	}
	return nil
}

func (m *midReconcileSourceMutatorClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GetKind() == "NodePool" && m.mutated {
		m.mutatedBeforeNPUpdate = true
	}
	return m.Client.Update(ctx, obj, opts...)
}

func (m *midReconcileSourceMutatorClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if uList, ok := list.(*unstructured.UnstructuredList); ok && uList.GroupVersionKind() == gvkMachine && m.sourceName == "" && !m.mutated {
		m.mutated = true
		m.mutate()
	}
	return m.Client.List(ctx, list, opts...)
}

func TestMidReconcileSourceConfigMapMutationPreventsCompletionCertification(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	cm := testMutableConfigMap("corp-kc", "clusters", "config", validKubeletPayload("corp-kc", "200Mi"))
	createCM(f, cm)
	snapV1 := snapshotName("example", cm, false)

	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "corp-kc"}},
	}}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // actuates pool-0 to snapV1
	completeConfigWorker(f, "pool-0", "v1-hash")

	// Mutate corp-kc to v2 mid-reconcile AFTER pool-0 assessment succeeds, right before completeConfigurationPlan!
	var snapV2, hashV2 string
	wrapper := &midReconcileSourceMutatorClient{
		Client: f.c,
		mutate: func() {
			cm.Data["config"] = validKubeletPayload("corp-kc", "450Mi")
			f.publish(cm)
			snapV2 = snapshotName("example", cm, false)
			hashV2 = upgradev1alpha1.ComputePlanHash(f.hcu().Spec, map[string]string{"corp-kc": upgradev1alpha1.ConfigMapContentDigest(cm)})
		},
	}
	f.r.Client = wrapper
	f.r.APIReader = wrapper

	res := f.step()
	if !wrapper.mutated {
		t.Fatal("expected mid-reconcile source ConfigMap mutation hook to fire")
	}
	got := f.hcu()
	if got.Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools {
		t.Fatalf("mid-reconcile TOCTOU certified Phase=%s instead of staying in UpgradingNodePools", got.Status.Phase)
	}
	if got.Status.CompletedPlanHash != "" {
		t.Fatalf("mid-reconcile TOCTOU certified CompletedPlanHash=%q", got.Status.CompletedPlanHash)
	}
	if res.RequeueAfter != 5*time.Second {
		t.Fatalf("RequeueAfter = %s, want 5s", res.RequeueAfter)
	}
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "corp-kc", true)

	// Next reconcile observes v2 from the start, rolls out snapV2, and certifies hashV2!
	f.r.Client = f.c
	f.r.APIReader = f.c
	f.step()
	if refs := extractLocalRefs(f.object("NodePool", "pool-0"), "spec", "config"); len(refs) != 1 || refs[0].Name != snapV2 {
		t.Fatalf("pool-0 spec.config = %v, want [%s]", refs, snapV2)
	}
	completeConfigWorker(f, "pool-0", "v2-hash")
	f.until(upgradev1alpha1.PhaseCompleted)
	if f.hcu().Status.CompletedPlanHash != hashV2 {
		t.Fatalf("CompletedPlanHash = %q, want %q", f.hcu().Status.CompletedPlanHash, hashV2)
	}
	assertSnapshotExists(t, f.c, "clusters", snapV1, "clusters/example", "corp-kc", false)
	assertSnapshotExists(t, f.c, "clusters", snapV2, "clusters/example", "corp-kc", true)
}

func TestMidReconcileSourceEditActuatesOnlyMaterializedSnapshots(t *testing.T) {
	for _, trigger := range []string{"source-read", "worker-assessment"} {
		t.Run(trigger, func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 2, 2)
			cm := testMutableConfigMap("shared", "clusters", "config", validKubeletPayload("shared", "200Mi"))
			cm.Data["tuning"] = "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers\n"
			createCM(f, cm)
			wantConfig, wantTuning := snapshotName("example", cm, false), snapshotName("example", cm, true)
			hcu := f.hcu()
			hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
			refs := []corev1.LocalObjectReference{{Name: cm.Name}}
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &refs, TuningConfig: &refs}}
			f.publish(hcu)
			f.until(upgradev1alpha1.PhaseUpgradingNodePools)

			wrapper := &midReconcileSourceMutatorClient{Client: f.c, mutate: func() {
				cm.Data["config"] = validKubeletPayload("shared", "400Mi")
				cm.Data["tuning"] = "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers-new\n"
				f.publish(cm)
			}}
			if trigger == "source-read" {
				wrapper.sourceName = cm.Name
			} else {
				wrapper.mutateOnMachineSet = true
			}
			f.r.Client, f.r.APIReader = wrapper, wrapper
			hcu = f.hcu()
			if _, _, err := f.r.reconcileNodePools(context.Background(), hcu, f.object("HostedCluster", "example")); err != nil {
				t.Fatal(err)
			}
			if !wrapper.mutated || !wrapper.mutatedBeforeNPUpdate {
				t.Fatalf("source edit hook must fire before NodePool actuation (mutated=%v, mutatedBeforeNPUpdate=%v)", wrapper.mutated, wrapper.mutatedBeforeNPUpdate)
			}
			inventory := f.hcu().Status.ManagedConfigMaps
			for _, name := range []string{"pool-0", "pool-1"} {
				np := f.object("NodePool", name)
				for field, want := range map[string]string{"config": wantConfig, "tuningConfig": wantTuning} {
					got := extractLocalRefs(np, "spec", field)
					if len(got) != 1 || got[0].Name != want {
						t.Fatalf("%s %s refs=%v, want materialized %s", name, field, got, want)
					}
					if !slices.Contains(inventory, want) {
						t.Fatalf("actuated %s absent from durable inventory %v", want, inventory)
					}
					assertSnapshotExists(t, f.c, "clusters", want, "clusters/example", cm.Name, true)
				}
			}
			assertSnapshotExists(t, f.c, "clusters", snapshotName("example", cm, false), "clusters/example", cm.Name, false)
			assertSnapshotExists(t, f.c, "clusters", snapshotName("example", cm, true), "clusters/example", cm.Name, false)
		})
	}
}
