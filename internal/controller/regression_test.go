package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// regressionClient keeps reconciliation tests independent of envtest and records
// spec writes separately from status writes.
type regressionClient struct {
	client.Client
	objects []client.Object
	writes  int
}

func (c *regressionClient) Get(_ context.Context, key client.ObjectKey, out client.Object, _ ...client.GetOption) error {
	for _, obj := range c.objects {
		if client.ObjectKeyFromObject(obj) == key && reflect.TypeOf(obj) == reflect.TypeOf(out) && obj.GetObjectKind().GroupVersionKind() == out.GetObjectKind().GroupVersionKind() {
			reflect.ValueOf(out).Elem().Set(reflect.ValueOf(obj.DeepCopyObject()).Elem())
			return nil
		}
	}
	return apierrors.NewNotFound(schema.GroupResource{Resource: "test"}, key.Name)
}

func matchesHCUFieldSelector(sel fields.Selector, u *upgradev1alpha1.HostedClusterUpgrade) bool {
	if sel == nil {
		return true
	}
	reqs := sel.Requirements()
	if len(reqs) == 0 {
		return sel.Matches(fields.Set{})
	}
	indexed := map[string][]string{
		"metadata.name":            {u.Name},
		"metadata.namespace":       {u.Namespace},
		controlPlaneNamespaceField: {WorkerControlPlaneNamespace(u.Namespace, u.Name)},
		sourceConfigMapField:       sourceConfigMapIndex(u),
	}
	for _, req := range reqs {
		vals, ok := indexed[req.Field]
		if !ok {
			return false
		}
		switch req.Operator {
		case selection.Equals, selection.DoubleEquals, selection.In:
			if !slices.Contains(vals, req.Value) {
				return false
			}
		case selection.NotEquals, selection.NotIn:
			if slices.Contains(vals, req.Value) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (c *regressionClient) List(_ context.Context, out client.ObjectList, opts ...client.ListOption) error {
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	if list, ok := out.(*corev1.SecretList); ok {
		list.Items = nil
		for _, obj := range c.objects {
			if s, ok := obj.(*corev1.Secret); ok && (options.Namespace == "" || s.Namespace == options.Namespace) && (options.LabelSelector == nil || options.LabelSelector.Matches(labels.Set(s.Labels))) {
				list.Items = append(list.Items, *s.DeepCopy())
			}
		}
		return nil
	}
	if list, ok := out.(*upgradev1alpha1.HostedClusterUpgradeList); ok {
		list.Items = nil
		for _, obj := range c.objects {
			u, ok := obj.(*upgradev1alpha1.HostedClusterUpgrade)
			if !ok || (options.Namespace != "" && u.Namespace != options.Namespace) {
				continue
			}
			if !matchesHCUFieldSelector(options.FieldSelector, u) {
				continue
			}
			list.Items = append(list.Items, *u.DeepCopy())
		}
		return nil
	}
	list := out.(*unstructured.UnstructuredList)
	list.Items = nil
	for _, obj := range c.objects {
		u, ok := obj.(*unstructured.Unstructured)
		if ok && u.GroupVersionKind() == list.GroupVersionKind() && (options.Namespace == "" || u.GetNamespace() == options.Namespace) {
			cluster, _, _ := unstructured.NestedString(u.Object, "spec", "clusterName")
			if options.FieldSelector != nil && !options.FieldSelector.Matches(fields.Set{nodePoolClusterField: cluster}) {
				continue
			}
			list.Items = append(list.Items, *u.DeepCopy())
		}
	}
	return nil
}

func (c *regressionClient) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	if _, secret := obj.(*corev1.Secret); secret {
		obj.SetResourceVersion(obj.GetResourceVersion() + "-next")
	}
	if _, downstream := obj.(*unstructured.Unstructured); downstream {
		c.writes++
	}
	return c.store(obj)
}

func (c *regressionClient) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	if _, downstream := obj.(*unstructured.Unstructured); downstream {
		c.writes++
	}
	return c.store(obj)
}

func (c *regressionClient) Delete(_ context.Context, obj client.Object, _ ...client.DeleteOption) error {
	for i, old := range c.objects {
		if client.ObjectKeyFromObject(old) == client.ObjectKeyFromObject(obj) && reflect.TypeOf(old) == reflect.TypeOf(obj) && old.GetObjectKind().GroupVersionKind() == obj.GetObjectKind().GroupVersionKind() {
			c.objects = append(c.objects[:i], c.objects[i+1:]...)
			return nil
		}
	}
	return apierrors.NewNotFound(schema.GroupResource{Resource: "test"}, obj.GetName())
}

func (c *regressionClient) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	for _, old := range c.objects {
		if client.ObjectKeyFromObject(old) == client.ObjectKeyFromObject(obj) && reflect.TypeOf(old) == reflect.TypeOf(obj) && old.GetObjectKind().GroupVersionKind() == obj.GetObjectKind().GroupVersionKind() {
			return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "test"}, obj.GetName())
		}
	}
	if obj.GetUID() == "" {
		obj.SetUID(types.UID(obj.GetName() + "-uid"))
	}
	if obj.GetResourceVersion() == "" {
		obj.SetResourceVersion("1")
	}
	c.objects = append(c.objects, obj.DeepCopyObject().(client.Object))
	return nil
}

func (c *regressionClient) store(obj client.Object) error {
	for i, old := range c.objects {
		if client.ObjectKeyFromObject(old) == client.ObjectKeyFromObject(obj) && reflect.TypeOf(old) == reflect.TypeOf(obj) && old.GetObjectKind().GroupVersionKind() == obj.GetObjectKind().GroupVersionKind() {
			c.objects[i] = obj.DeepCopyObject().(client.Object)
			return nil
		}
	}
	return fmt.Errorf("object not found: %s", obj.GetName())
}

type regressionStatusWriter struct {
	client.SubResourceWriter
	c *regressionClient
}

func (c *regressionClient) Status() client.SubResourceWriter {
	return regressionStatusWriter{c: c}
}

func (s regressionStatusWriter) Update(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
	return s.c.store(obj)
}

func (s regressionStatusWriter) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
	return s.c.store(obj)
}

func regressionImage(version string) string {
	return fmt.Sprintf("quay.io/ocp:%s-x86_64@sha256:%x", version, sha256.Sum256([]byte(version)))
}

func regressionHC(version string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvkHC)
	u.SetNamespace("clusters")
	u.SetName("example")
	u.SetUID("hc-uid")
	u.SetGeneration(1)
	_ = unstructured.SetNestedField(u.Object, "a5e99fb2-0598-4b34-9081-14236b744c16", "spec", "clusterID")
	_ = unstructured.SetNestedField(u.Object, regressionImage(version), "spec", "release", "image")
	_ = unstructured.SetNestedSlice(u.Object, []interface{}{map[string]interface{}{
		"state": "Completed", "version": version, "image": regressionImage(version),
	}}, "status", "version", "history")
	history, _, _ := unstructured.NestedSlice(u.Object, "status", "version", "history")
	_ = unstructured.SetNestedSlice(u.Object, history, "status", "controlPlaneVersion", "history")
	_ = unstructured.SetNestedField(u.Object, int64(1), "status", "controlPlaneVersion", "observedGeneration")
	setHealthyHostedClusterStatus(u, time.Now())
	return u
}

func setHealthyHostedClusterStatus(hc *unstructured.Unstructured, now time.Time) {
	conditions := []interface{}{}
	for _, typ := range []string{"Available", "ClusterVersionAvailable", "ClusterVersionSucceeding", "ClusterVersionUpgradeable"} {
		conditions = append(conditions, map[string]interface{}{
			"type": typ, "status": "True", "reason": "AsExpected", "message": "Ready",
			"lastTransitionTime": now.Format(time.RFC3339), "observedGeneration": hc.GetGeneration(),
		})
	}
	_ = unstructured.SetNestedSlice(hc.Object, conditions, "status", "conditions")
}

func regressionHCU(phase upgradev1alpha1.UpgradePhase) *upgradev1alpha1.HostedClusterUpgrade {
	return &upgradev1alpha1.HostedClusterUpgrade{
		ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "example", UID: "upgrade-uid", Generation: 1},
		Spec:       upgradev1alpha1.HostedClusterUpgradeSpec{TargetReleaseImage: regressionImage("4.21.0")},
		Status:     upgradev1alpha1.HostedClusterUpgradeStatus{Phase: phase},
	}
}

func reconcileRegression(t *testing.T, c *regressionClient) *upgradev1alpha1.HostedClusterUpgrade {
	t.Helper()
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: c, ReleaseResolver: fixtureReleaseResolver{}, GuestAccess: legacyGuest(c, nil, nil)}
	key := client.ObjectKey{Namespace: "clusters", Name: "example"}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	hcu := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := c.Get(context.Background(), key, hcu); err != nil {
		t.Fatal(err)
	}
	return hcu
}

// Direct scheduler tests still have actual management source objects. The reader
// is explicit so a missing production APIReader can never become a test bypass.
func workerSource(c *regressionClient, hcu *upgradev1alpha1.HostedClusterUpgrade) client.Reader {
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(hcu), &upgradev1alpha1.HostedClusterUpgrade{}); err != nil {
		c.objects = append(c.objects, hcu)
	}
	hc := &unstructured.Unstructured{}
	hc.SetGroupVersionKind(gvkHC)
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(hcu), hc); err != nil {
		hc = regressionHC("4.21.0")
		hc.SetName(hcu.Name)
		hc.SetNamespace(hcu.Namespace)
		c.objects = append(c.objects, hc)
	}
	return c
}

func TestCompletedUpgradeNewTarget(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%t", changed), func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
			hcu.Status.ObservedGeneration = 1
			hcu.Status.ControlPlaneStatus.TargetReleaseImage = hcu.Spec.TargetReleaseImage
			started := metav1.NewTime(time.Now().Add(-time.Hour))
			hcu.Status.StartTime, hcu.Status.CompletionTime = &started, &started
			if changed {
				hcu.Generation = 2
				hcu.Spec.TargetReleaseImage = regressionImage("4.22.0")
			}
			c := &regressionClient{objects: []client.Object{hcu, regressionHC("4.21.0")}}
			got := reconcileRegression(t, c)
			if changed {
				if got.Status.Phase != upgradev1alpha1.PhasePreflightChecks || got.Status.CompletionTime != nil || got.Status.StartTime != nil || got.Status.ControlPlaneStatus.TargetReleaseImage != "" {
					t.Fatalf("new target retained completed state: %+v", got.Status)
				}
			} else if got.Status.Phase != upgradev1alpha1.PhaseCompleted {
				t.Fatalf("unchanged target restarted: %s", got.Status.Phase)
			}
			if got.Status.ObservedGeneration != hcu.Generation {
				t.Fatalf("observed generation = %d, want %d", got.Status.ObservedGeneration, hcu.Generation)
			}
		})
	}
}

func regressionNP(name, group string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvkNP)
	u.SetNamespace("clusters")
	u.SetName(name)
	u.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": group})
	_ = unstructured.SetNestedField(u.Object, "example", "spec", "clusterName")
	_ = unstructured.SetNestedField(u.Object, "AWS", "spec", "platform", "type")
	_ = unstructured.SetNestedField(u.Object, "Replace", "spec", "management", "upgradeType")
	_ = unstructured.SetNestedField(u.Object, regressionImage("4.20.0"), "spec", "release", "image")
	_ = unstructured.SetNestedField(u.Object, int64(1), "status", "replicas")
	return u
}

func TestNodePoolGroupSafety(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprintf("duplicate=%t", duplicate), func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "infra"}}
			group := "unknown"
			if duplicate {
				group = "infra"
				hcu.Spec.NodePoolGroups = append(hcu.Spec.NodePoolGroups, upgradev1alpha1.NodePoolGroupSpec{Name: "infra"})
			}
			c := &regressionClient{objects: []client.Object{regressionNP("workers", group)}}
			r := &HostedClusterUpgradeReconciler{Client: c}
			_, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0"))
			if err == nil || c.writes != 0 || hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
				t.Fatalf("invalid groups must block without mutations: err=%v writes=%d phase=%s", err, c.writes, hcu.Status.Phase)
			}
		})
	}
}

func TestControllerVersionSafety(t *testing.T) {
	for _, phase := range []upgradev1alpha1.UpgradePhase{upgradev1alpha1.PhasePreflightChecks, upgradev1alpha1.PhaseUpgradingControlPlane, upgradev1alpha1.PhaseUpgradingNodePools} {
		for _, target := range []string{regressionImage("4.19.0"), regressionImage("5.0.0"), regressionImage("4.22.0"), "invalid"} {
			t.Run(string(phase)+"/"+target, func(t *testing.T) {
				hcu := regressionHCU(phase)
				hcu.Spec.TargetReleaseImage = target
				c := &regressionClient{objects: []client.Object{hcu, regressionHC("4.20.0"), regressionNP("workers", "")}}
				got := reconcileRegression(t, c)
				if got.Status.Phase != upgradev1alpha1.PhaseBlocked || c.writes != 0 {
					t.Fatalf("unsafe path was not blocked before writes: phase=%s writes=%d", got.Status.Phase, c.writes)
				}
			})
		}
	}
}

func TestControllerRecoveryAtTargetVerifiesComponents(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingControlPlane)
	c := &regressionClient{objects: []client.Object{hcu, regressionHC("4.21.0")}}
	got := reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("already-target recovery bypassed component verification: %s", got.Status.Phase)
	}
	got = reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseVerifyingControlPlane {
		t.Fatalf("missing CPCs must prevent workers: %s", got.Status.Phase)
	}
}

func TestBootstrapSameVersionSameDigestAllowed(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseIdle)
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	hc := regressionHC("4.20.0")
	np := regressionNP("workers", "")
	md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
	c := &regressionClient{objects: []client.Object{hcu, hc, np, md}}
	addReadyCP(c, hc)

	var got *upgradev1alpha1.HostedClusterUpgrade
	for range 5 {
		got = reconcileRegression(t, c)
		if got.Status.Phase == upgradev1alpha1.PhaseBlocked {
			t.Fatalf("bootstrap same-version same-digest was unexpectedly blocked: %s", got.Status.Message)
		}
		if got.Status.Phase == upgradev1alpha1.PhaseCompleted {
			break
		}
	}
	if got.Status.Phase != upgradev1alpha1.PhaseCompleted || c.writes != 0 {
		t.Fatalf("aligned bootstrap did not complete without downstream writes: phase=%s writes=%d", got.Status.Phase, c.writes)
	}
}

func TestBootstrapSameVersionDifferentDigestBlocked(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.Spec.TargetReleaseImage = fmt.Sprintf("quay.io/ocp:4.20.0-x86_64@sha256:%x", sha256.Sum256([]byte("different-digest")))
	c := &regressionClient{objects: []client.Object{hcu, regressionHC("4.20.0"), regressionNP("workers", "")}}
	got := reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseBlocked {
		t.Fatalf("same-version differing digest was not blocked: phase=%s", got.Status.Phase)
	}
}

func TestNamespaceFilterTrimsAccidentalQuotesAndLogsSkip(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseIdle)
	hcu.SetNamespace("bit-ros-hcp-clusters")
	hc := regressionHC("4.20.0")
	hc.SetNamespace("bit-ros-hcp-clusters")
	np := regressionNP("workers", "")
	np.SetNamespace("bit-ros-hcp-clusters")
	md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
	md.SetNamespace(WorkerControlPlaneNamespace("bit-ros-hcp-clusters", "example"))
	c := &regressionClient{objects: []client.Object{hcu, hc, np, md}}
	addReadyCP(c, hc)
	defer clearUpgradeGauges("bit-ros-hcp-clusters", "example")

	// 1. When configured with accidental quotes: "\"bit-ros-hcp-clusters\"", it must trim and reconcile.
	r := &HostedClusterUpgradeReconciler{
		Client:                 c,
		APIReader:              c,
		ReleaseResolver:        fixtureReleaseResolver{},
		GuestAccess:            legacyGuest(c, nil, nil),
		HostedClusterNamespace: "\"bit-ros-hcp-clusters\"",
	}
	key := client.ObjectKey{Namespace: "bit-ros-hcp-clusters", Name: "example"}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	got := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase == "" {
		t.Fatal("accidental quotes in HostedClusterNamespace caused reconcile to silently skip")
	}

	// 2. When configured with a truly different namespace, it must skip reconciliation.
	hcu2 := regressionHCU("")
	hcu2.SetNamespace("other-namespace")
	hcu2.SetName("other")
	c2 := &regressionClient{objects: []client.Object{hcu2}}
	r2 := &HostedClusterUpgradeReconciler{
		Client:                 c2,
		APIReader:              c2,
		ReleaseResolver:        fixtureReleaseResolver{},
		GuestAccess:            legacyGuest(c2, nil, nil),
		HostedClusterNamespace: "bit-ros-hcp-clusters",
	}
	key2 := client.ObjectKey{Namespace: "other-namespace", Name: "other"}
	if _, err := r2.Reconcile(context.Background(), ctrl.Request{NamespacedName: key2}); err != nil {
		t.Fatal(err)
	}
	got2 := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := c2.Get(context.Background(), key2, got2); err != nil {
		t.Fatal(err)
	}
	if got2.Status.Phase != "" {
		t.Fatalf("expected reconcile to skip outside target namespace, got phase: %s", got2.Status.Phase)
	}
}

func TestNodePoolReadinessEvidence(t *testing.T) {
	for _, tt := range []struct {
		name                              string
		replicas, ready, unready          int64
		version                           string
		info                              bool
		wantTotal, wantUpdated, wantReady int32
	}{
		{"version alone", 3, 0, 0, "4.21.0", false, 3, 0, 0},
		{"target ready", 3, 3, 0, "4.21.0", true, 3, 3, 3},
		{"target unready", 3, 0, 3, "4.21.0", true, 3, 3, 0},
		{"old ready", 3, 3, 0, "4.20.0", true, 3, 0, 0},
		{"newer is not target", 3, 3, 0, "4.22.0", true, 3, 0, 0},
		{"desired exceeds observed", 1, 1, 0, "4.21.0", true, 3, 1, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			np := regressionNP("workers", "")
			_ = unstructured.SetNestedField(np.Object, int64(3), "spec", "replicas")
			_ = unstructured.SetNestedField(np.Object, tt.replicas, "status", "replicas")
			_ = unstructured.SetNestedField(np.Object, tt.version, "status", "version")
			if tt.info {
				_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{
					"ocpVersion": tt.version, "readyNodeCount": tt.ready, "unreadyNodeCount": tt.unready,
				}}, "status", "nodesInfo", "nodeVersions")
			}
			total, updated, ready := GetNodePoolNodeCounts(np, regressionImage("4.21.0"))
			if total != tt.wantTotal || updated != tt.wantUpdated || ready != tt.wantReady {
				t.Fatalf("counts = %d/%d/%d, want %d/%d/%d", total, updated, ready, tt.wantTotal, tt.wantUpdated, tt.wantReady)
			}
		})
	}
}

func TestNodePoolMissingReadinessDoesNotComplete(t *testing.T) {
	for _, missingReplicas := range []bool{false, true} {
		t.Run(fmt.Sprintf("missingReplicas=%t", missingReplicas), func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			np := regressionNP("workers", "")
			_ = unstructured.SetNestedField(np.Object, hcu.Spec.TargetReleaseImage, "spec", "release", "image")
			_ = unstructured.SetNestedField(np.Object, "4.21.0", "status", "version")
			if missingReplicas {
				unstructured.RemoveNestedField(np.Object, "status", "replicas")
			}
			c := &regressionClient{objects: []client.Object{np}}
			r := &HostedClusterUpgradeReconciler{Client: c}
			if _, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
				t.Fatal(err)
			}
			if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
				t.Fatal("NodePool completed without node readiness evidence")
			}
		})
	}
}

func TestLiveNodePoolGroupReorganization(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseCompleted)
	hcu.Status.ObservedGeneration = 1
	hcu.Status.ControlPlaneStatus.TargetReleaseImage = hcu.Spec.TargetReleaseImage
	started := metav1.NewTime(time.Now().Add(-time.Hour))
	hcu.Status.StartTime, hcu.Status.CompletionTime = &started, &started
	t3 := metav1.NewTime(time.Date(2026, 8, 15, 3, 0, 0, 0, time.UTC))
	t2 := metav1.NewTime(time.Date(2026, 8, 15, 4, 0, 0, 0, time.UTC))
	// Place az3 ahead of az2 so spec priority differs from alphabetical name order.
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "az3", StartAt: &t3},
		{Name: "az2", StartAt: &t2},
	}

	readyPool := func(name, group string) []client.Object {
		np := regressionNP(name, group)
		_ = unstructured.SetNestedField(np.Object, hcu.Spec.TargetReleaseImage, "spec", "release", "image")
		_ = unstructured.SetNestedField(np.Object, "4.21.0", "status", "version")
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{
			"ocpVersion": "4.21.0", "readyNodeCount": int64(1), "unreadyNodeCount": int64(0),
		}}, "status", "nodesInfo", "nodeVersions")
		return []client.Object{np, readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)}
	}

	poolAZ2 := readyPool("pool-az2", "")
	poolAZ3 := readyPool("pool-az3", "")
	hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{
		{Name: "pool-az2", Group: "default", Phase: "Completed", TargetReleaseImage: hcu.Spec.TargetReleaseImage},
		{Name: "pool-az3", Group: "default", Phase: "Completed", TargetReleaseImage: hcu.Spec.TargetReleaseImage},
	}

	c := &regressionClient{objects: append(append([]client.Object{hcu, regressionHC("4.21.0")}, poolAZ2...), poolAZ3...)}
	addReadyCP(c, regressionHC("4.21.0"))

	// 1. Add group labels to existing unlabeled NodePools while HCU is Completed.
	poolAZ2[0].SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "az2"})
	poolAZ3[0].SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "az3"})
	got := reconcileRegression(t, c)
	if c.writes != 0 {
		t.Fatalf("live reorganization mutated downstream objects: writes=%d", c.writes)
	}
	if got.Status.Phase != upgradev1alpha1.PhaseCompleted {
		t.Fatalf("phase = %s, want Completed (%s)", got.Status.Phase, got.Status.Message)
	}
	if len(got.Status.NodePoolStatuses) != 2 ||
		got.Status.NodePoolStatuses[0].Name != "pool-az3" || got.Status.NodePoolStatuses[0].Group != "az3" || !got.Status.NodePoolStatuses[0].ScheduledStart.Equal(&t3) ||
		got.Status.NodePoolStatuses[1].Name != "pool-az2" || got.Status.NodePoolStatuses[1].Group != "az2" || !got.Status.NodePoolStatuses[1].ScheduledStart.Equal(&t2) {
		t.Fatalf("NodePoolStatuses not reorganized by spec.nodePoolGroups priority: %+v", got.Status.NodePoolStatuses)
	}
	if got.Status.AggregatedNodeStatus.Total != 2 || got.Status.AggregatedNodeStatus.Updated != 2 || got.Status.AggregatedNodeStatus.Ready != 2 {
		t.Fatalf("unexpected aggregated counts: %+v", got.Status.AggregatedNodeStatus)
	}

	// 2. Unknown group label blocks without silently omitting the pool, then recovers to Completed when fixed.
	poolAZ2[0].SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "unknown-group"})
	got = reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseBlocked || got.Status.PhaseBeforeBlock != upgradev1alpha1.PhaseCompleted {
		t.Fatalf("unknown group did not block with Completed recovery phase: %+v", got.Status)
	}
	if len(got.Status.NodePoolStatuses) != 2 || got.Status.NodePoolStatuses[1].Name != "pool-az2" || got.Status.NodePoolStatuses[1].Group != "unknown-group" {
		t.Fatalf("unknown-group pool omitted or not updated: %+v", got.Status.NodePoolStatuses)
	}
	poolAZ2[0].SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": "az2"})
	got = reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseCompleted || got.Status.PhaseBeforeBlock != "" {
		t.Fatalf("fixing group label did not recover Completed state: %+v", got.Status)
	}

	// 3. Reorganization also works while Paused (observe-only) without actuation.
	paused := "true"
	got.Spec.PausedUntil = &paused
	if err := c.store(got); err != nil {
		t.Fatal(err)
	}
	poolAZ3[0].SetLabels(nil)
	got = reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhasePaused || c.writes != 0 {
		t.Fatalf("paused reorganization failed or actuated: phase=%s writes=%d", got.Status.Phase, c.writes)
	}
	if got.Status.NodePoolStatuses[0].Name != "pool-az2" || got.Status.NodePoolStatuses[0].Group != "az2" ||
		got.Status.NodePoolStatuses[1].Name != "pool-az3" || got.Status.NodePoolStatuses[1].Group != "default" || got.Status.NodePoolStatuses[1].ScheduledStart != nil {
		t.Fatalf("paused reorganization order/group wrong: %+v", got.Status.NodePoolStatuses)
	}

	// 4. Newly created already-at-target NodePool is enrolled into Completed status under its group.
	got.Spec.PausedUntil = nil
	if err := c.store(got); err != nil {
		t.Fatal(err)
	}
	c.objects = append(c.objects, readyPool("pool-extra", "az3")...)
	got = reconcileRegression(t, c)
	if got.Status.Phase != upgradev1alpha1.PhaseCompleted || len(got.Status.NodePoolStatuses) != 3 ||
		got.Status.NodePoolStatuses[0].Name != "pool-extra" || got.Status.NodePoolStatuses[0].Group != "az3" {
		t.Fatalf("completed cluster did not enroll new target-aligned pool in group order: %+v", got.Status.NodePoolStatuses)
	}
}

func TestRegressionClientHCUFieldSelectorRequirements(t *testing.T) {
	ctx := context.Background()
	withCMs := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	withCMs.Name = "cluster-with-cms"
	withCMs.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{
		Name:   "default",
		Config: &[]corev1.LocalObjectReference{{Name: "cm-a"}, {Name: "cm-b"}},
	}}
	withoutCMs := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	withoutCMs.Name = "cluster-no-cms"

	c := &regressionClient{objects: []client.Object{withCMs, withoutCMs}}

	var list upgradev1alpha1.HostedClusterUpgradeList
	if err := c.List(ctx, &list, client.MatchingFields{sourceConfigMapField: "clusters/cm-b"}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "cluster-with-cms" {
		t.Fatalf("multi-value sourceConfigMapField match got %+v", list.Items)
	}

	// Absent keys MUST NOT be coerced to "".
	if err := c.List(ctx, &list, client.MatchingFields{sourceConfigMapField: ""}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("empty-string selector falsely matched HCU without source ConfigMaps: %+v", list.Items)
	}

	if err := c.List(ctx, &list, client.MatchingFieldsSelector{Selector: fields.OneTermNotEqualSelector(sourceConfigMapField, "clusters/cm-a")}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "cluster-no-cms" {
		t.Fatalf("NotEquals selector got %+v, want [cluster-no-cms]", list.Items)
	}

	combined := fields.AndSelectors(
		fields.OneTermEqualSelector(controlPlaneNamespaceField, "clusters-cluster-with-cms"),
		fields.OneTermEqualSelector(sourceConfigMapField, "clusters/missing"),
	)
	if err := c.List(ctx, &list, client.MatchingFieldsSelector{Selector: combined}); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("combined AND selector falsely matched partial field: %+v", list.Items)
	}
}
