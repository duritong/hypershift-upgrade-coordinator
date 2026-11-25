package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func configProtectionClient(t *testing.T, hcu *upgradev1alpha1.HostedClusterUpgrade, hooks interceptor.Funcs, objects ...client.Object) client.WithWatch {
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
		WithInterceptorFuncs(hooks).Build()
}

func readProtectionInventory(t *testing.T, c client.Reader, key client.ObjectKey, want ...string) *upgradev1alpha1.HostedClusterUpgrade {
	t.Helper()
	hcu := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := c.Get(context.Background(), key, hcu); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(hcu.Status.ProtectedConfigMaps, want) {
		t.Fatalf("persisted protection inventory = %v, want %v", hcu.Status.ProtectedConfigMaps, want)
	}
	return hcu
}

func assertConfigProtection(t *testing.T, c client.Reader, cm *corev1.ConfigMap, finalizer string, want bool) {
	t.Helper()
	fresh := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cm), fresh); err != nil {
		t.Fatal(err)
	}
	if got := controllerutil.ContainsFinalizer(fresh, finalizer); got != want {
		t.Fatalf("ConfigMap %s finalizer %s present = %t, want %t", cm.Name, finalizer, got, want)
	}
}

func TestConfigProtectionInventoryPrecedesInterruptedAttach(t *testing.T) {
	for _, storedBeforeError := range []bool{false, true} {
		name := "patch rejected"
		if storedBeforeError {
			name = "patch stored but response lost"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "a"}, {Name: "b"}}}}
			key := client.ObjectKeyFromObject(hcu)
			fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
			a := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "a"}}
			b := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "b"}}
			interrupted := errors.New("interrupted attach")
			fail := true
			c := configProtectionClient(t, hcu, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					readProtectionInventory(t, c, key, "a", "b")
					if fail && obj.GetName() == "b" {
						if storedBeforeError {
							if err := c.Patch(ctx, obj, patch, opts...); err != nil {
								return err
							}
						}
						return interrupted
					}
				}
				return c.Patch(ctx, obj, patch, opts...)
			}}, a, b)
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if err := r.reconcileConfigProtection(ctx, hcu, false); !errors.Is(err, interrupted) {
				t.Fatalf("attach error = %v, want interruption", err)
			}
			assertConfigProtection(t, c, a, fin, true)
			assertConfigProtection(t, c, b, fin, storedBeforeError)

			// A new reconciliation must recover solely from persisted API state.
			hcu = readProtectionInventory(t, c, key, "a", "b")
			fail = false
			r = &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if err := r.reconcileConfigProtection(ctx, hcu, false); err != nil {
				t.Fatal(err)
			}
			assertConfigProtection(t, c, b, fin, true)

			// Even after both references disappear, deletion can find every attachment.
			hcu.Spec.NodePoolGroups = nil
			if err := c.Update(ctx, hcu); err != nil {
				t.Fatal(err)
			}
			hcu = readProtectionInventory(t, c, key, "a", "b")
			if err := r.cleanupAllConfigProtection(ctx, hcu); err != nil {
				t.Fatal(err)
			}
			assertConfigProtection(t, c, a, fin, false)
			assertConfigProtection(t, c, b, fin, false)
		})
	}
}

func TestConfigProtectionStatusFailureBlocksAllAttachments(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "a"}, {Name: "b"}}}}
	a := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "a"}}
	b := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "b"}}
	unavailable := errors.New("status unavailable")
	fail := true
	patches := 0
	c := configProtectionClient(t, hcu, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if subresource == "status" && fail {
				return unavailable
			}
			return c.SubResource(subresource).Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			return c.Patch(ctx, obj, patch, opts...)
		},
	}, a, b)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	if err := r.reconcileConfigProtection(ctx, hcu, false); !errors.Is(err, unavailable) {
		t.Fatalf("protection error = %v, want status failure", err)
	}
	if patches != 0 || len(hcu.Status.ProtectedConfigMaps) != 0 {
		t.Fatalf("failed inventory write allowed mutation: patches=%d local inventory=%v", patches, hcu.Status.ProtectedConfigMaps)
	}
	readProtectionInventory(t, c, client.ObjectKeyFromObject(hcu))
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	assertConfigProtection(t, c, a, fin, false)
	assertConfigProtection(t, c, b, fin, false)

	// Reusing the local object cannot skip the previously failed status write.
	fail = false
	if err := r.reconcileConfigProtection(ctx, hcu, false); err != nil {
		t.Fatal(err)
	}
	readProtectionInventory(t, c, client.ObjectKeyFromObject(hcu), "a", "b")
	assertConfigProtection(t, c, a, fin, true)
	assertConfigProtection(t, c, b, fin, true)
}

func TestConfigProtectionRemovalRetainsDurableInventoryOnFailure(t *testing.T) {
	for _, failStatus := range []bool{false, true} {
		name := "partial finalizer removal"
		if failStatus {
			name = "inventory write after removal"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
			hcu.Status.ProtectedConfigMaps = []string{"a", "b", "keep"}
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{{Name: "keep"}}}}
			fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
			foreign := configInUseFinalizer(hcu.Namespace, "another-cluster")
			a := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "a", Finalizers: []string{fin, foreign}}}
			b := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "b", Finalizers: []string{fin, foreign}}}
			keep := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "keep", Finalizers: []string{fin}}}
			interrupted := errors.New("interrupted removal")
			fail := true
			c := configProtectionClient(t, hcu, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if fail && !failStatus && obj.GetName() == "b" {
						return interrupted
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
				SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if fail && failStatus && subresource == "status" {
						return interrupted
					}
					return c.SubResource(subresource).Update(ctx, obj, opts...)
				},
			}, a, b, keep)
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if err := r.reconcileConfigProtection(ctx, hcu, true); !errors.Is(err, interrupted) {
				t.Fatalf("cleanup error = %v, want interruption", err)
			}
			if !slices.Equal(hcu.Status.ProtectedConfigMaps, []string{"a", "b", "keep"}) {
				t.Fatalf("failed cleanup dropped local inventory: %v", hcu.Status.ProtectedConfigMaps)
			}
			assertConfigProtection(t, c, a, fin, false)
			assertConfigProtection(t, c, b, fin, !failStatus)
			hcu = readProtectionInventory(t, c, client.ObjectKeyFromObject(hcu), "a", "b", "keep")
			fail = false
			r = &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
			if err := r.reconcileConfigProtection(ctx, hcu, true); err != nil {
				t.Fatal(err)
			}
			readProtectionInventory(t, c, client.ObjectKeyFromObject(hcu), "keep")
			assertConfigProtection(t, c, a, fin, false)
			assertConfigProtection(t, c, b, fin, false)
			assertConfigProtection(t, c, a, foreign, true)
			assertConfigProtection(t, c, b, foreign, true)
			assertConfigProtection(t, c, keep, fin, true)
		})
	}
}

func TestConfigProtectionDeletionRetriesDiscoveryAndPartialRemoval(t *testing.T) {
	ctx := context.Background()
	hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
	hcu.Status.ProtectedConfigMaps = []string{"a"}
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &[]corev1.LocalObjectReference{}}}
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	foreign := configInUseFinalizer(hcu.Namespace, "another-cluster")
	a := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "a", Finalizers: []string{fin, foreign}}}
	b := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: hcu.Namespace, Name: "b", Finalizers: []string{fin, foreign}}}
	pool := regressionNP("workers", "")
	pool.Object["spec"].(map[string]interface{})["config"] = []interface{}{map[string]interface{}{"name": "b"}}
	interrupted := errors.New("cleanup interrupted")
	failList, failPatch := true, true
	patches := 0
	c := configProtectionClient(t, hcu, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if failList {
				return interrupted
			}
			return c.List(ctx, list, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			if failPatch && obj.GetName() == "b" {
				return interrupted
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}, a, b, pool)
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	if err := r.cleanupAllConfigProtection(ctx, hcu); !errors.Is(err, interrupted) {
		t.Fatalf("deletion discovery error = %v, want interruption", err)
	}
	if patches != 0 {
		t.Fatalf("cleanup mutated finalizers despite failed discovery: %d patches", patches)
	}
	assertConfigProtection(t, c, a, fin, true)
	assertConfigProtection(t, c, b, fin, true)
	failList = false
	if err := r.cleanupAllConfigProtection(ctx, hcu); !errors.Is(err, interrupted) {
		t.Fatalf("deletion cleanup error = %v, want partial failure", err)
	}
	assertConfigProtection(t, c, a, fin, false)
	assertConfigProtection(t, c, b, fin, true)
	hcu = readProtectionInventory(t, c, client.ObjectKeyFromObject(hcu), "a")
	failPatch = false
	r = &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
	if err := r.cleanupAllConfigProtection(ctx, hcu); err != nil {
		t.Fatal(err)
	}
	assertConfigProtection(t, c, a, fin, false)
	assertConfigProtection(t, c, b, fin, false)
	assertConfigProtection(t, c, a, foreign, true)
	assertConfigProtection(t, c, b, foreign, true)
}
