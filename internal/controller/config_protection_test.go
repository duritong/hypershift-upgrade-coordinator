package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func configSnapshotClient(t *testing.T, hcu *upgradev1alpha1.HostedClusterUpgrade, hooks interceptor.Funcs, objects ...client.Object) client.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(hcu).
		WithObjects(append([]client.Object{hcu}, objects...)...).
		WithIndex(regressionNP("index", ""), nodePoolClusterField, nodePoolClusterIndex).
		WithIndex(&upgradev1alpha1.HostedClusterUpgrade{}, sourceConfigMapField, sourceConfigMapIndex).
		WithInterceptorFuncs(hooks).Build()
}

func readManagedInventory(t *testing.T, c client.Reader, key client.ObjectKey, want ...string) *upgradev1alpha1.HostedClusterUpgrade {
	t.Helper()
	hcu := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := c.Get(context.Background(), key, hcu); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(hcu.Status.ManagedConfigMaps, want) {
		t.Fatalf("persisted snapshot inventory = %v, want %v", hcu.Status.ManagedConfigMaps, want)
	}
	return hcu
}

func assertSnapshotExists(t *testing.T, c client.Reader, namespace, name, wantOwner, wantSource string, want bool) {
	t.Helper()
	cm := &corev1.ConfigMap{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, cm)
	if !want {
		if !apierrors.IsNotFound(err) {
			t.Fatalf("ConfigMap %s still present or unexpected error: %v", name, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("expected snapshot ConfigMap %s to exist, got: %v", name, err)
	}
	if cm.Immutable == nil || !*cm.Immutable {
		t.Fatalf("snapshot ConfigMap %s is not immutable", name)
	}
	if len(cm.OwnerReferences) != 0 {
		t.Fatalf("snapshot ConfigMap %s must not have OwnerReferences: %+v", name, cm.OwnerReferences)
	}
	if cm.Labels[configSnapshotLabel] != "true" {
		t.Fatalf("snapshot ConfigMap %s missing label %s=true: %v", name, configSnapshotLabel, cm.Labels)
	}
	if cm.Annotations[configSnapshotOwnerAnnotation] != wantOwner {
		t.Fatalf("snapshot ConfigMap %s owner = %q, want %q", name, cm.Annotations[configSnapshotOwnerAnnotation], wantOwner)
	}
	if wantSource != "" && cm.Annotations[configSnapshotSourceAnnotation] != wantSource {
		t.Fatalf("snapshot ConfigMap %s source = %q, want %q", name, cm.Annotations[configSnapshotSourceAnnotation], wantSource)
	}
}

func TestConfigSnapshotInventoryPrecedesInterruptedCreate(t *testing.T) {
	for _, mode := range []string{"create rejected", "already exists race"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
				Name:   "default",
				Config: &[]corev1.LocalObjectReference{{Name: "a"}, {Name: "b"}},
			}}
			key := client.ObjectKeyFromObject(hcu)
			owner := hcu.Namespace + "/" + hcu.Name
			a := testMutableConfigMap("a", hcu.Namespace, "config", validKubeletPayload("a", "200Mi"))
			b := testMutableConfigMap("b", hcu.Namespace, "config", "apiVersion: machineconfiguration.openshift.io/v1\nkind: MachineConfig\nmetadata:\n  name: b\n")
			snapA := snapshotName(hcu.Name, a, false)
			snapB := snapshotName(hcu.Name, b, false)
			wantInv := []string{snapA, snapB}
			slices.Sort(wantInv)

			interrupted := errors.New("interrupted create")
			fail := true
			c := configSnapshotClient(t, hcu, interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok {
						// Write-ahead status inventory MUST already be persisted before any Create!
						readManagedInventory(t, c, key, wantInv...)
						if fail && obj.GetName() == snapB {
							if mode == "already exists race" {
								if err := c.Create(ctx, obj, opts...); err != nil {
									return err
								}
								return apierrors.NewAlreadyExists(corev1.Resource("configmaps"), obj.GetName())
							}
							return interrupted
						}
					}
					return c.Create(ctx, obj, opts...)
				},
			}, a, b)
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			_, err := r.reconcileConfigSnapshots(ctx, hcu, false)
			if mode == "create rejected" {
				if !errors.Is(err, interrupted) {
					t.Fatalf("create error = %v, want interruption", err)
				}
				assertSnapshotExists(t, c, hcu.Namespace, snapA, owner, "a", true)
				assertSnapshotExists(t, c, hcu.Namespace, snapB, owner, "b", false)

				// Recovery from persisted API state alone
				hcu = readManagedInventory(t, c, key, wantInv...)
				fail = false
				r = &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
				if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); err != nil {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatalf("AlreadyExists race should succeed idempotently when owned, got: %v", err)
			}
			assertSnapshotExists(t, c, hcu.Namespace, snapA, owner, "a", true)
			assertSnapshotExists(t, c, hcu.Namespace, snapB, owner, "b", true)

			// Even after spec references disappear, HCU deletion cleans up unused snapshots in ManagedConfigMaps.
			hcu = readManagedInventory(t, c, key, wantInv...)
			hcu.Spec.NodePoolGroups = nil
			if err := c.Update(ctx, hcu); err != nil {
				t.Fatal(err)
			}
			if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); err != nil {
				t.Fatal(err)
			}
			assertSnapshotExists(t, c, hcu.Namespace, snapA, owner, "a", false)
			assertSnapshotExists(t, c, hcu.Namespace, snapB, owner, "b", false)
		})
	}
}

func TestConfigSnapshotStatusFailureBlocksAllCreates(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "a"}, {Name: "b"}},
	}}
	a := testMutableConfigMap("a", hcu.Namespace, "config", validKubeletPayload("a", "200Mi"))
	b := testMutableConfigMap("b", hcu.Namespace, "config", "apiVersion: machineconfiguration.openshift.io/v1\nkind: MachineConfig\nmetadata:\n  name: b\n")
	snapA := snapshotName(hcu.Name, a, false)
	snapB := snapshotName(hcu.Name, b, false)
	wantInv := []string{snapA, snapB}
	slices.Sort(wantInv)

	unavailable := errors.New("status unavailable")
	fail := true
	creates := 0
	c := configSnapshotClient(t, hcu, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if subresource == "status" && fail {
				return unavailable
			}
			return c.SubResource(subresource).Update(ctx, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates++
			return c.Create(ctx, obj, opts...)
		},
	}, a, b)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); !errors.Is(err, unavailable) {
		t.Fatalf("snapshot error = %v, want status failure", err)
	}
	if creates != 0 || len(hcu.Status.ManagedConfigMaps) != 0 {
		t.Fatalf("failed inventory write allowed mutation or retained dirty slice: creates=%d local=%v", creates, hcu.Status.ManagedConfigMaps)
	}
	readManagedInventory(t, c, client.ObjectKeyFromObject(hcu))
	owner := hcu.Namespace + "/" + hcu.Name
	assertSnapshotExists(t, c, hcu.Namespace, snapA, owner, "a", false)
	assertSnapshotExists(t, c, hcu.Namespace, snapB, owner, "b", false)

	// Reusing the local object must still persist write-ahead inventory on retry.
	fail = false
	if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); err != nil {
		t.Fatal(err)
	}
	readManagedInventory(t, c, client.ObjectKeyFromObject(hcu), wantInv...)
	assertSnapshotExists(t, c, hcu.Namespace, snapA, owner, "a", true)
	assertSnapshotExists(t, c, hcu.Namespace, snapB, owner, "b", true)
}

func TestConfigSnapshotRejectsUnownedMutableOrTerminatingCollision(t *testing.T) {
	for _, defect := range []string{"foreign owner", "missing label", "mutable", "terminating", "mismatched data", "extra data key", "binary data"} {
		t.Run(defect, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			src := testMutableConfigMap("src", hcu.Namespace, "config", validKubeletPayload("src", "200Mi"))
			snapName := snapshotName(hcu.Name, src, false)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
				Name:   "default",
				Config: &[]corev1.LocalObjectReference{{Name: "src"}},
			}}
			immutable := true
			colliding := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: hcu.Namespace,
					Name:      snapName,
					Labels:    map[string]string{configSnapshotLabel: "true"},
					Annotations: map[string]string{
						configSnapshotOwnerAnnotation:  hcu.Namespace + "/" + hcu.Name,
						configSnapshotSourceAnnotation: "src",
					},
				},
				Immutable: &immutable,
				Data:      map[string]string{"config": src.Data["config"]},
			}
			switch defect {
			case "foreign owner":
				colliding.Annotations[configSnapshotOwnerAnnotation] = hcu.Namespace + "/other-cluster"
			case "mutable":
				colliding.Immutable = nil
			case "terminating":
				now := metav1.Now()
				colliding.DeletionTimestamp = &now
				colliding.Finalizers = []string{"example.com/hold"}
			case "missing label":
				colliding.Labels = nil
			case "mismatched data":
				colliding.Data["config"] = validKubeletPayload("src", "999Mi")
			case "extra data key":
				colliding.Data["extra"] = "unexpected"
			case "binary data":
				colliding.BinaryData = map[string][]byte{"raw": []byte("unexpected")}
			}
			c := configSnapshotClient(t, hcu, interceptor.Funcs{}, src, colliding)
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); err == nil {
				t.Fatalf("expected error for %s snapshot collision, got nil", defect)
			}
		})
	}
}

func TestConfigSnapshotGCRetainsDurableInventoryOnFailure(t *testing.T) {
	for _, failStatus := range []bool{false, true} {
		name := "partial delete failure"
		if failStatus {
			name = "inventory write after delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
			owner := hcu.Namespace + "/" + hcu.Name
			keepSrc := testMutableConfigMap("keep", hcu.Namespace, "config", validKubeletPayload("keep", "250Mi"))
			keepSnap := snapshotName(hcu.Name, keepSrc, false)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
				Name:   "default",
				Config: &[]corev1.LocalObjectReference{{Name: "keep"}},
			}}
			oldSnapA := "example-old-a-huc-1111111111"
			oldSnapB := "example-old-b-huc-2222222222"
			foreignSnap := "other-cluster-shared-huc-3333333333"
			initialInv := []string{keepSnap, oldSnapA, oldSnapB, foreignSnap}
			slices.Sort(initialInv)
			hcu.Status.ManagedConfigMaps = slices.Clone(initialInv)

			immutable := true
			mkSnap := func(snapName, snapOwner string) *corev1.ConfigMap {
				return &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:   hcu.Namespace,
						Name:        snapName,
						Labels:      map[string]string{configSnapshotLabel: "true"},
						Annotations: map[string]string{configSnapshotOwnerAnnotation: snapOwner, configSnapshotSourceAnnotation: "src"},
					},
					Immutable: &immutable,
					Data:      map[string]string{"config": keepSrc.Data["config"]},
				}
			}
			cmA := mkSnap(oldSnapA, owner)
			cmB := mkSnap(oldSnapB, owner)
			cmKeep := mkSnap(keepSnap, owner)
			cmForeign := mkSnap(foreignSnap, hcu.Namespace+"/other-cluster")

			interrupted := errors.New("interrupted gc")
			fail := true
			c := configSnapshotClient(t, hcu, interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if fail && !failStatus && obj.GetName() == oldSnapB {
						return interrupted
					}
					return c.Delete(ctx, obj, opts...)
				},
				SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if fail && failStatus && subresource == "status" {
						return interrupted
					}
					return c.SubResource(subresource).Update(ctx, obj, opts...)
				},
			}, keepSrc, cmA, cmB, cmKeep, cmForeign)

			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); !errors.Is(err, interrupted) {
				t.Fatalf("gc error = %v, want interruption", err)
			}
			if !slices.Equal(hcu.Status.ManagedConfigMaps, initialInv) {
				t.Fatalf("failed gc mutated in-memory inventory: %v, want %v", hcu.Status.ManagedConfigMaps, initialInv)
			}
			assertSnapshotExists(t, c, hcu.Namespace, oldSnapA, owner, "src", false)
			assertSnapshotExists(t, c, hcu.Namespace, oldSnapB, owner, "src", !failStatus)
			assertSnapshotExists(t, c, hcu.Namespace, foreignSnap, hcu.Namespace+"/other-cluster", "src", true)
			hcu = readManagedInventory(t, c, client.ObjectKeyFromObject(hcu), initialInv...)

			fail = false
			r = &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); err != nil {
				t.Fatal(err)
			}
			readManagedInventory(t, c, client.ObjectKeyFromObject(hcu), keepSnap)
			assertSnapshotExists(t, c, hcu.Namespace, oldSnapA, owner, "src", false)
			assertSnapshotExists(t, c, hcu.Namespace, oldSnapB, owner, "src", false)
			assertSnapshotExists(t, c, hcu.Namespace, keepSnap, owner, "src", true)
			assertSnapshotExists(t, c, hcu.Namespace, foreignSnap, hcu.Namespace+"/other-cluster", "src", true)
		})
	}
}

func TestConfigSnapshotDeletionPreservesLiveAndDeletesUnused(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
	owner := hcu.Namespace + "/" + hcu.Name
	unusedA := "example-unused-a-huc-1111111111"
	unusedB := "example-unused-b-huc-2222222222"
	activeSnap := "example-active-huc-3333333333"
	foreignSnap := "other-unused-huc-4444444444"
	hcu.Status.ManagedConfigMaps = []string{activeSnap, foreignSnap, unusedA, unusedB}

	immutable := true
	mkSnap := func(name, snapOwner string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   hcu.Namespace,
				Name:        name,
				Labels:      map[string]string{configSnapshotLabel: "true"},
				Annotations: map[string]string{configSnapshotOwnerAnnotation: snapOwner, configSnapshotSourceAnnotation: "src"},
			},
			Immutable: &immutable,
			Data:      map[string]string{"config": validKubeletPayload("kc", "200Mi")},
		}
	}
	pool := regressionNP("workers", "")
	_ = unstructured.SetNestedSlice(pool.Object, []interface{}{map[string]interface{}{"name": activeSnap}}, "spec", "config")

	interrupted := errors.New("cleanup interrupted")
	failList, failDelete := true, true
	deletes := 0
	c := configSnapshotClient(t, hcu, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if failList {
				return interrupted
			}
			return c.List(ctx, list, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			deletes++
			if failDelete && obj.GetName() == unusedB {
				return interrupted
			}
			return c.Delete(ctx, obj, opts...)
		},
	}, mkSnap(unusedA, owner), mkSnap(unusedB, owner), mkSnap(activeSnap, owner), mkSnap(foreignSnap, hcu.Namespace+"/other"), pool)

	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); !errors.Is(err, interrupted) {
		t.Fatalf("deletion discovery error = %v, want interruption", err)
	}
	if deletes != 0 {
		t.Fatalf("cleanup deleted snapshots despite failed NodePool discovery: %d deletes", deletes)
	}

	failList = false
	if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); !errors.Is(err, interrupted) {
		t.Fatalf("deletion partial error = %v, want interruption", err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, unusedA, owner, "src", false)
	assertSnapshotExists(t, c, hcu.Namespace, unusedB, owner, "src", true)
	assertSnapshotExists(t, c, hcu.Namespace, activeSnap, owner, "src", true)

	failDelete = false
	if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, hcu.Namespace, unusedA, owner, "src", false)
	assertSnapshotExists(t, c, hcu.Namespace, unusedB, owner, "src", false)
	// Active snapshot mounted by live NodePool and foreign snapshot MUST remain intact!
	assertSnapshotExists(t, c, hcu.Namespace, activeSnap, owner, "src", true)
	assertSnapshotExists(t, c, hcu.Namespace, foreignSnap, hcu.Namespace+"/other", "src", true)
}

func TestConfigSnapshotMultiClusterIsolationAndSourceWatchRouting(t *testing.T) {
	ctx := context.Background()
	shared := testMutableConfigMap("shared-kc", "clusters", "config", validKubeletPayload("shared-kc", "250Mi"))
	shared.Data["extra-ignored"] = "not-copied"

	hcuA := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcuA.Name = "cluster-a"
	hcuA.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "shared-kc"}},
	}}
	hcuB := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcuB.Name = "cluster-b"
	hcuB.Spec.NodePoolConfigs = []upgradev1alpha1.NodePoolConfigSpec{{
		Name:   "workers-b",
		Config: &[]corev1.LocalObjectReference{{Name: "shared-kc"}},
	}}
	npB := regressionNP("workers-b", "")
	_ = unstructured.SetNestedField(npB.Object, "cluster-b", "spec", "clusterName")

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(hcuA, hcuB).
		WithObjects(hcuA, hcuB, npB, shared).
		WithIndex(regressionNP("index", ""), nodePoolClusterField, nodePoolClusterIndex).
		WithIndex(&upgradev1alpha1.HostedClusterUpgrade{}, sourceConfigMapField, sourceConfigMapIndex).
		Build()
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}

	if _, err := r.reconcileConfigSnapshots(ctx, hcuA, false); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileConfigSnapshots(ctx, hcuB, false); err != nil {
		t.Fatal(err)
	}
	snapA := snapshotName("cluster-a", shared, false)
	snapB := snapshotName("cluster-b", shared, false)
	if snapA == snapB {
		t.Fatalf("clusters sharing source ConfigMap collided on snapshot name %q", snapA)
	}
	assertSnapshotExists(t, c, "clusters", snapA, "clusters/cluster-a", "shared-kc", true)
	assertSnapshotExists(t, c, "clusters", snapB, "clusters/cluster-b", "shared-kc", true)

	// Verify snapshot Data copies ONLY the role key ("config").
	gotSnapA := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "clusters", Name: snapA}, gotSnapA); err != nil {
		t.Fatal(err)
	}
	if len(gotSnapA.Data) != 1 || gotSnapA.Data["config"] != shared.Data["config"] {
		t.Fatalf("snapshot Data = %v, want only config payload", gotSnapA.Data)
	}

	// Source ConfigMap event routes to BOTH cluster-a and cluster-b; snapshot events are ignored!
	srcMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "shared-kc"},
	}
	reqs := r.mapConfigMapToHostedClusterUpgrade(ctx, srcMeta)
	wantReqs := []reconcile.Request{
		{NamespacedName: client.ObjectKey{Namespace: "clusters", Name: "cluster-a"}},
		{NamespacedName: client.ObjectKey{Namespace: "clusters", Name: "cluster-b"}},
	}
	if !slices.Equal(reqs, wantReqs) {
		t.Fatalf("source ConfigMap routed %v, want %v", reqs, wantReqs)
	}
	snapMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "clusters",
			Name:      snapA,
			Labels:    map[string]string{configSnapshotLabel: "true"},
		},
	}
	if !sourceConfigMapPredicate.Create(event.CreateEvent{Object: srcMeta}) {
		t.Fatal("sourceConfigMapPredicate dropped non-snapshot source ConfigMap event")
	}
	if sourceConfigMapPredicate.Create(event.CreateEvent{Object: snapMeta}) {
		t.Fatal("sourceConfigMapPredicate failed to filter coordinator snapshot ConfigMap event")
	}
	if got := r.mapConfigMapToHostedClusterUpgrade(ctx, snapMeta); len(got) != 0 {
		t.Fatalf("snapshot ConfigMap triggered reconcile requests: %v", got)
	}

	// Deleting/GCing cluster-a must never touch cluster-b's snapshot!
	if err := c.Get(ctx, client.ObjectKeyFromObject(hcuA), hcuA); err != nil {
		t.Fatal(err)
	}
	hcuA.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{}}}
	if err := c.Update(ctx, hcuA); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileConfigSnapshots(ctx, hcuA, true); err != nil {
		t.Fatal(err)
	}
	assertSnapshotExists(t, c, "clusters", snapA, "clusters/cluster-a", "shared-kc", false)
	assertSnapshotExists(t, c, "clusters", snapB, "clusters/cluster-b", "shared-kc", true)
}

func TestConfigSnapshotCleanupUsesLiveNodePoolReferences(t *testing.T) {
	for _, cleanup := range []bool{false, true} {
		name := "completed GC"
		if cleanup {
			name = "finalizer cleanup"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
			owner := hcu.Namespace + "/" + hcu.Name
			hcu.Status.ManagedConfigMaps = []string{"active-config", "active-tuning", "unused"}
			immutable := true
			objects := make([]client.Object, 0, 5)
			for _, name := range hcu.Status.ManagedConfigMaps {
				objects = append(objects, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:   hcu.Namespace,
						Name:        name,
						Labels:      map[string]string{configSnapshotLabel: "true"},
						Annotations: map[string]string{configSnapshotOwnerAnnotation: owner},
					},
					Immutable: &immutable,
					Data:      map[string]string{"config": validKubeletPayload("kc", "200Mi")},
				})
			}
			pool := regressionNP("workers", "")
			_ = unstructured.SetNestedSlice(pool.Object, []interface{}{map[string]interface{}{"name": "active-config"}}, "spec", "config")
			_ = unstructured.SetNestedSlice(pool.Object, []interface{}{map[string]interface{}{"name": "active-tuning"}}, "spec", "tuningConfig")
			other := regressionNP("other-workers", "")
			_ = unstructured.SetNestedField(other.Object, "other-cluster", "spec", "clusterName")
			_ = unstructured.SetNestedSlice(other.Object, []interface{}{map[string]interface{}{"name": "unused"}}, "spec", "config")
			objects = append(objects, pool, other)
			liveLists := 0
			live := configSnapshotClient(t, hcu, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					options := (&client.ListOptions{}).ApplyOptions(opts)
					if options.FieldSelector != nil && !options.FieldSelector.Empty() {
						t.Fatal("authoritative list must not use cache-only field selectors")
					}
					if options.Namespace != hcu.Namespace {
						t.Fatalf("list namespace = %q", options.Namespace)
					}
					liveLists++
					return c.List(ctx, list, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					options := (&client.DeleteOptions{}).ApplyOptions(opts)
					if options.Preconditions == nil || options.Preconditions.UID == nil || options.Preconditions.ResourceVersion == nil ||
						*options.Preconditions.UID != obj.GetUID() || *options.Preconditions.ResourceVersion != obj.GetResourceVersion() {
						t.Fatal("snapshot delete missing object identity/version preconditions")
					}
					return c.Delete(ctx, obj, opts...)
				},
			}, objects...)
			// Writes reach the live API, but cached NodePool discovery misses all pools.
			cached := interceptor.NewClient(live, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					list.(*unstructured.UnstructuredList).Items = nil
					return nil
				},
			})
			r := &HostedClusterUpgradeReconciler{Client: cached, APIReader: live}
			if cleanup {
				if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); err != nil {
					t.Fatal(err)
				}
				readManagedInventory(t, live, client.ObjectKeyFromObject(hcu), "active-config", "active-tuning")
			}
			if liveLists != 1 {
				t.Fatalf("authoritative NodePool lists = %d, want 1", liveLists)
			}
			assertSnapshotExists(t, live, hcu.Namespace, "active-config", owner, "", true)
			assertSnapshotExists(t, live, hcu.Namespace, "active-tuning", owner, "", true)
			assertSnapshotExists(t, live, hcu.Namespace, "unused", owner, "", false)
		})
	}
}

func TestConfigSnapshotDualRoleSourceReadOnce(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	refs := []corev1.LocalObjectReference{{Name: "shared"}}
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:         "default",
		Config:       &refs,
		TuningConfig: &refs,
	}}
	src := testMutableConfigMap("shared", hcu.Namespace, "config", validKubeletPayload("kc", "200Mi"))
	src.Data["tuning"] = "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: tuned\n"
	reads := 0
	c := configSnapshotClient(t, hcu, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if key.Name == src.Name {
				reads++
				if reads > 1 {
					obj.(*corev1.ConfigMap).Data["tuning"] = "invalid changed payload"
				}
			}
			return nil
		},
	}, src)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	digests, err := r.reconcileConfigSnapshots(ctx, hcu, false)
	if err != nil {
		t.Fatal(err)
	}
	if reads != 1 || len(digests) != 1 || digests[src.Name] != upgradev1alpha1.ConfigMapContentDigest(src) {
		t.Fatalf("source reads = %d, digests = %v", reads, digests)
	}
	for _, isTuning := range []bool{false, true} {
		snap := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: snapshotName(hcu.Name, src, isTuning)}, snap); err != nil {
			t.Fatal(err)
		}
		key := "config"
		if isTuning {
			key = "tuning"
		}
		if len(snap.Data) != 1 || snap.Data[key] != src.Data[key] {
			t.Fatalf("snapshot payload = %v, want original %s payload", snap.Data, key)
		}
	}
}

func TestConfigSnapshotRejectsAggregateSingletonsBeforeMutation(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "a"}, {Name: "b"}},
	}}
	a := testMutableConfigMap("a", hcu.Namespace, "config", validKubeletPayload("a", "200Mi"))
	b := testMutableConfigMap("b", hcu.Namespace, "config", validKubeletPayload("b", "300Mi"))
	pool := regressionNP("workers", "")
	_ = unstructured.SetNestedSlice(pool.Object, []interface{}{map[string]interface{}{"name": "existing"}}, "spec", "config")
	mutations := 0
	c := configSnapshotClient(t, hcu, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			mutations++
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			mutations++
			return c.Update(ctx, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			mutations++
			return c.SubResource(subresource).Update(ctx, obj, opts...)
		},
	}, a, b, pool)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	digests, err := r.reconcileConfigSnapshots(ctx, hcu, false)
	if err == nil || digests != nil {
		t.Fatalf("aggregate singleton validation = (%v, %v), want nil digests and error", digests, err)
	}
	if mutations != 0 || len(hcu.Status.ManagedConfigMaps) != 0 {
		t.Fatalf("invalid aggregate plan mutated state: writes=%d inventory=%v", mutations, hcu.Status.ManagedConfigMaps)
	}
	readManagedInventory(t, c, client.ObjectKeyFromObject(hcu))
	assertSnapshotExists(t, c, hcu.Namespace, snapshotName(hcu.Name, a, false), "", "", false)
	assertSnapshotExists(t, c, hcu.Namespace, snapshotName(hcu.Name, b, false), "", "", false)
	gotPool := &unstructured.Unstructured{}
	gotPool.SetGroupVersionKind(gvkNP)
	if err := c.Get(ctx, client.ObjectKeyFromObject(pool), gotPool); err != nil {
		t.Fatal(err)
	}
	if refs := extractLocalRefs(gotPool, "spec", "config"); !slices.Equal(refs, []corev1.LocalObjectReference{{Name: "existing"}}) {
		t.Fatalf("invalid aggregate plan changed NodePool refs: %v", refs)
	}
}
