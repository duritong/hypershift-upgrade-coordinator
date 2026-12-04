package v1alpha1

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestConfigReferenceLimits(t *testing.T) {
	for _, field := range []string{"group config", "group tuning", "pool config", "pool tuning"} {
		for _, tc := range []struct {
			name    string
			count   int
			last    string
			wantErr string
		}{
			{name: "unmanaged", count: -1},
			{name: "explicit clear", count: 0},
			{name: "one", count: 1},
			{name: "boundary", count: 10},
			{name: "over limit", count: 11, wantErr: "at most 10"},
			{name: "duplicate", count: 2, last: "config-0", wantErr: "duplicates reference"},
			{name: "whitespace", count: 1, last: " \t", wantErr: "must not be blank"},
		} {
			t.Run(field+"/"+tc.name, func(t *testing.T) {
				var refs *[]corev1.LocalObjectReference
				if tc.count >= 0 {
					values := make([]corev1.LocalObjectReference, tc.count)
					for i := range values {
						values[i].Name = fmt.Sprintf("config-%d", i)
					}
					if tc.last != "" {
						values[len(values)-1].Name = tc.last
					}
					refs = &values
				}
				spec := HostedClusterUpgradeSpec{}
				switch field {
				case "group config":
					spec.NodePoolGroups = []NodePoolGroupSpec{{Name: "workers", Config: refs}}
				case "group tuning":
					spec.NodePoolGroups = []NodePoolGroupSpec{{Name: "workers", TuningConfig: refs}}
				case "pool config":
					spec.NodePoolConfigs = []NodePoolConfigSpec{{Name: "workers", Config: refs}}
				case "pool tuning":
					spec.NodePoolConfigs = []NodePoolConfigSpec{{Name: "workers", TuningConfig: refs}}
				}
				check := func(err error) {
					t.Helper()
					if tc.wantErr == "" {
						if err != nil {
							t.Fatalf("valid references rejected: %v", err)
						}
					} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("error = %v, want %q", err, tc.wantErr)
					}
				}
				check(ValidateUpgradeSpecFields(spec))
				// Admission must reject bad references before any cluster lookup.
				if tc.wantErr != "" {
					validator := &HostedClusterUpgradeCustomValidator{}
					obj := &HostedClusterUpgrade{Spec: spec}
					_, err := validator.ValidateCreate(context.Background(), obj)
					check(err)
					_, err = validator.ValidateUpdate(context.Background(), obj.DeepCopy(), obj)
					check(err)
				}
			})
		}
	}
}

func TestTuningPayloadSupportedGVKsAndDocuments(t *testing.T) {
	const tuned = "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: workers\n"
	const performance = "apiVersion: performance.openshift.io/v2\nkind: PerformanceProfile\nmetadata:\n  name: workers\n"
	for _, tc := range []struct {
		name    string
		payload string
		wantErr bool
	}{
		{"Tuned", tuned, false},
		{"PerformanceProfile v2", performance, false},
		{"no trailing newline", strings.TrimSuffix(tuned, "\n"), false},
		{"document start", "---\n" + tuned, false},
		{"PerformanceProfile v1", strings.ReplaceAll(performance, "/v2", "/v1"), true},
		{"legacy performance group", strings.ReplaceAll(performance, "performance.openshift.io/v2", "performance.operator.openshift.io/v1"), true},
		{"Tuned wrong version", strings.ReplaceAll(tuned, "/v1", "/v2"), true},
		{"wrong kind for tuned group", strings.ReplaceAll(tuned, "kind: Tuned", "kind: PerformanceProfile"), true},
		{"wrong kind for performance group", strings.ReplaceAll(performance, "kind: PerformanceProfile", "kind: Tuned"), true},
		{"two Tuned documents", tuned + "---\n" + tuned, true},
		{"mixed documents", tuned + "---\n" + performance, true},
		{"leading empty document", "---\n---\n" + tuned, true},
		{"comment only", "# not a manifest\n", true},
		{"empty", "", true},
		{"malformed", "apiVersion: [\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			immutable := true
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "tuning", Namespace: "clusters"},
				Immutable:  &immutable,
				Data:       map[string]string{"tuning": tc.payload},
			}
			if err := ValidateConfigMapPayload(cm, true); (err != nil) != tc.wantErr {
				t.Fatalf("ValidateConfigMapPayload() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

type fakeConfigReader struct {
	hc       *unstructured.Unstructured
	pools    []unstructured.Unstructured
	cms      map[string]*corev1.ConfigMap
	getErr   error
	listErr  error
	getCalls int
	cmCalls  int
}

func (r *fakeConfigReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	r.getCalls++
	if r.getErr != nil {
		return r.getErr
	}
	switch out := obj.(type) {
	case *corev1.ConfigMap:
		r.cmCalls++
		cm, ok := r.cms[key.Namespace+"/"+key.Name]
		if !ok {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, key.Name)
		}
		*out = *cm.DeepCopy()
		return nil
	case *unstructured.Unstructured:
		if r.hc == nil || r.hc.GetNamespace() != key.Namespace || r.hc.GetName() != key.Name {
			return apierrors.NewNotFound(schema.GroupResource{Group: "hypershift.openshift.io", Resource: "hostedclusters"}, key.Name)
		}
		*out = *r.hc.DeepCopy()
		return nil
	default:
		return fmt.Errorf("unexpected Get object type %T", obj)
	}
}

func (r *fakeConfigReader) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.listErr != nil {
		return r.listErr
	}
	uList, ok := list.(*unstructured.UnstructuredList)
	if !ok {
		return fmt.Errorf("unexpected List object type %T", list)
	}
	var listOpts client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&listOpts)
	}
	uList.Items = nil
	for _, item := range r.pools {
		if listOpts.Namespace == "" || item.GetNamespace() == listOpts.Namespace {
			uList.Items = append(uList.Items, *item.DeepCopy())
		}
	}
	return nil
}

func makeImmutableCM(name, ns, uid, key, payload string) *corev1.ConfigMap {
	immutable := true
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID(uid),
		},
		Immutable: &immutable,
		Data:      map[string]string{key: payload},
	}
}

func TestComputePlanHashCanonicalInvariance(t *testing.T) {
	const target = "quay.io/ocp:4.21.0-x86_64@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	t1 := metav1.NewTime(time.Date(2026, 5, 1, 1, 0, 0, 0, time.UTC))
	t2 := metav1.NewTime(time.Date(2026, 5, 1, 2, 0, 0, 0, time.UTC))

	cfgA := []corev1.LocalObjectReference{{Name: "cm-a"}}
	cfgB := []corev1.LocalObjectReference{{Name: "cm-b"}}
	digests := map[string]string{"cm-a": "dig-a", "cm-b": "dig-b"}

	base := HostedClusterUpgradeSpec{
		TargetReleaseImage: target,
		NodePoolGroups: []NodePoolGroupSpec{
			{Name: "infra", StartAt: &t1, Config: &cfgA},
			{Name: "compute", StartAt: &t2, Config: &cfgB},
		},
	}
	baseHash := ComputePlanHash(base, digests)

	// Reordering groups + adding schedule-only groups + adding no-op nodePoolConfigs entries must not change hash.
	reorderedWithScheduleGroups := HostedClusterUpgradeSpec{
		TargetReleaseImage: target,
		NodePoolGroups: []NodePoolGroupSpec{
			{Name: "canary", StartAt: &t1},
			{Name: "compute", StartAt: &t1, Config: &cfgB},
			{Name: "infra", StartAt: &t2, Config: &cfgA},
			{Name: "batch", StartAt: &t2},
		},
		NodePoolConfigs: []NodePoolConfigSpec{
			{Name: "pool-noop"},
		},
	}
	if got := ComputePlanHash(reorderedWithScheduleGroups, digests); got != baseHash {
		t.Fatalf("ComputePlanHash changed under schedule-only group addition/reordering: got %s, want %s", got, baseHash)
	}

	// Schedule-only spec matches completely empty groups/poolConfigs.
	emptySpec := HostedClusterUpgradeSpec{TargetReleaseImage: target}
	scheduleOnlySpec := HostedClusterUpgradeSpec{
		TargetReleaseImage: target,
		NodePoolGroups: []NodePoolGroupSpec{
			{Name: "infra", StartAt: &t1},
			{Name: "compute", StartAt: &t2},
		},
		NodePoolConfigs: []NodePoolConfigSpec{
			{Name: "workers-0"},
		},
	}
	if got, want := ComputePlanHash(scheduleOnlySpec, nil), ComputePlanHash(emptySpec, nil); got != want {
		t.Fatalf("schedule-only groups altered plan hash: got %s, want %s", got, want)
	}

	// &[]ImageContentSource(nil) and &[]ImageContentSource{} must produce identical hash,
	// while remaining distinct from nil (unmanaged).
	var nilSlice []ImageContentSource
	emptySlice := []ImageContentSource{}
	specNilSlicePtr := HostedClusterUpgradeSpec{
		TargetReleaseImage: target,
		ControlPlane:       ControlPlaneUpgradeSpec{ImageContentSources: &nilSlice},
	}
	specEmptySlicePtr := HostedClusterUpgradeSpec{
		TargetReleaseImage: target,
		ControlPlane:       ControlPlaneUpgradeSpec{ImageContentSources: &emptySlice},
	}
	hashNilSlicePtr := ComputePlanHash(specNilSlicePtr, nil)
	hashEmptySlicePtr := ComputePlanHash(specEmptySlicePtr, nil)
	if hashNilSlicePtr != hashEmptySlicePtr {
		t.Fatalf("nil-slice pointer vs empty-slice pointer ImageContentSources produced different hashes: %s vs %s", hashNilSlicePtr, hashEmptySlicePtr)
	}
	if hashNilSlicePtr == ComputePlanHash(emptySpec, nil) {
		t.Fatal("explicit empty ImageContentSources must differ from unmanaged nil ImageContentSources")
	}
}

func TestLocalBoundsAndMirrorUniqueness(t *testing.T) {
	// Duplicate mirrors rejected; distinct mirrors accepted.
	dupMirrors := HostedClusterUpgradeSpec{
		ControlPlane: ControlPlaneUpgradeSpec{
			ImageContentSources: &[]ImageContentSource{
				{Source: "quay.io/org/repo", Mirrors: []string{"mirror-a.example.com/repo", "mirror-a.example.com/repo"}},
			},
		},
	}
	if err := ValidateUpgradeSpecFields(dupMirrors); err == nil || !strings.Contains(err.Error(), "duplicates mirror") {
		t.Fatalf("expected duplicate mirror error, got: %v", err)
	}

	distinctMirrors := HostedClusterUpgradeSpec{
		ControlPlane: ControlPlaneUpgradeSpec{
			ImageContentSources: &[]ImageContentSource{
				{Source: "quay.io/org/repo", Mirrors: []string{"mirror-a.example.com/repo", "mirror-b.example.com/repo"}},
			},
		},
	}
	if err := ValidateUpgradeSpecFields(distinctMirrors); err != nil {
		t.Fatalf("distinct mirrors rejected: %v", err)
	}

	// NodePoolConfigs max 128
	pools128 := make([]NodePoolConfigSpec, 128)
	for i := range pools128 {
		pools128[i] = NodePoolConfigSpec{Name: fmt.Sprintf("pool-%d", i)}
	}
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{NodePoolConfigs: pools128}); err != nil {
		t.Fatalf("128 nodePoolConfigs rejected: %v", err)
	}
	pools129 := append(append([]NodePoolConfigSpec(nil), pools128...), NodePoolConfigSpec{Name: "pool-128"})
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{NodePoolConfigs: pools129}); err == nil || !strings.Contains(err.Error(), "at most 128") {
		t.Fatalf("expected 129 nodePoolConfigs rejection, got: %v", err)
	}

	// ImageContentSources max 255
	ics255 := make([]ImageContentSource, 255)
	for i := range ics255 {
		ics255[i] = ImageContentSource{Source: fmt.Sprintf("quay.io/org/repo-%d", i)}
	}
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{ControlPlane: ControlPlaneUpgradeSpec{ImageContentSources: &ics255}}); err != nil {
		t.Fatalf("255 imageContentSources rejected: %v", err)
	}
	ics256 := append(append([]ImageContentSource(nil), ics255...), ImageContentSource{Source: "quay.io/org/repo-255"})
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{ControlPlane: ControlPlaneUpgradeSpec{ImageContentSources: &ics256}}); err == nil || !strings.Contains(err.Error(), "at most 255") {
		t.Fatalf("expected 256 imageContentSources rejection, got: %v", err)
	}

	// Mirrors max 255
	mirrors255 := make([]string, 255)
	for i := range mirrors255 {
		mirrors255[i] = fmt.Sprintf("mirror-%d.example.com/repo", i)
	}
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{
		ControlPlane: ControlPlaneUpgradeSpec{
			ImageContentSources: &[]ImageContentSource{{Source: "quay.io/org/repo", Mirrors: mirrors255}},
		},
	}); err != nil {
		t.Fatalf("255 mirrors rejected: %v", err)
	}
	mirrors256 := append(append([]string(nil), mirrors255...), "mirror-255.example.com/repo")
	if err := ValidateUpgradeSpecFields(HostedClusterUpgradeSpec{
		ControlPlane: ControlPlaneUpgradeSpec{
			ImageContentSources: &[]ImageContentSource{{Source: "quay.io/org/repo", Mirrors: mirrors256}},
		},
	}); err == nil || !strings.Contains(err.Error(), "at most 255") {
		t.Fatalf("expected 256 mirrors rejection, got: %v", err)
	}
}

func TestSingletonKubeletConfigAndPerformanceProfile(t *testing.T) {
	const ns = "clusters"
	const kc1 = "apiVersion: machineconfiguration.openshift.io/v1\nkind: KubeletConfig\nmetadata:\n  name: kc-1\n"
	const kc2 = "apiVersion: machineconfiguration.openshift.io/v1\nkind: KubeletConfig\nmetadata:\n  name: kc-2\n"
	const mc1 = "apiVersion: machineconfiguration.openshift.io/v1\nkind: MachineConfig\nmetadata:\n  name: 99-worker-chrony\n"
	const pp1 = "apiVersion: performance.openshift.io/v2\nkind: PerformanceProfile\nmetadata:\n  name: pp-1\n"
	const pp2 = "apiVersion: performance.openshift.io/v2\nkind: PerformanceProfile\nmetadata:\n  name: pp-2\n"
	const tuned1 = "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: tuned-1\n"

	reader := &fakeConfigReader{
		cms: map[string]*corev1.ConfigMap{
			ns + "/cm-kc-1":   makeImmutableCM("cm-kc-1", ns, "u1", "config", kc1),
			ns + "/cm-kc-2":   makeImmutableCM("cm-kc-2", ns, "u2", "config", kc2),
			ns + "/cm-two-kc": makeImmutableCM("cm-two-kc", ns, "u3", "config", kc1+"---\n"+kc2),
			ns + "/cm-mc-kc":  makeImmutableCM("cm-mc-kc", ns, "u4", "config", mc1+"---\n"+kc1),
			ns + "/cm-mc-1":   makeImmutableCM("cm-mc-1", ns, "u5", "config", mc1),
			ns + "/cm-pp-1":   makeImmutableCM("cm-pp-1", ns, "u6", "tuning", pp1),
			ns + "/cm-pp-2":   makeImmutableCM("cm-pp-2", ns, "u7", "tuning", pp2),
			ns + "/cm-tuned":  makeImmutableCM("cm-tuned", ns, "u8", "tuning", tuned1),
		},
	}

	for _, tc := range []struct {
		name    string
		spec    HostedClusterUpgradeSpec
		wantErr string
	}{
		{
			name: "two KubeletConfigs in single ConfigMap rejected",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{{
					Name:   "infra",
					Config: &[]corev1.LocalObjectReference{{Name: "cm-two-kc"}},
				}},
			},
			wantErr: "KubeletConfig",
		},
		{
			name: "two KubeletConfigs across group ConfigMaps rejected",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{{
					Name:   "infra",
					Config: &[]corev1.LocalObjectReference{{Name: "cm-kc-1"}, {Name: "cm-kc-2"}},
				}},
			},
			wantErr: "spec.nodePoolGroups[0].config resolves 2 KubeletConfig",
		},
		{
			name: "two KubeletConfigs across nodePoolConfigs ConfigMaps rejected even after prior group cached CM",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{{
					Name:   "infra",
					Config: &[]corev1.LocalObjectReference{{Name: "cm-kc-1"}},
				}},
				NodePoolConfigs: []NodePoolConfigSpec{{
					Name:   "pool-a",
					Config: &[]corev1.LocalObjectReference{{Name: "cm-kc-1"}, {Name: "cm-mc-kc"}},
				}},
			},
			wantErr: "spec.nodePoolConfigs[0].config resolves 2 KubeletConfig",
		},
		{
			name: "two PerformanceProfiles across group tuningConfig rejected",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{{
					Name:         "compute",
					TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-pp-1"}, {Name: "cm-pp-2"}},
				}},
			},
			wantErr: "spec.nodePoolGroups[0].tuningConfig resolves 2 PerformanceProfile",
		},
		{
			name: "two PerformanceProfiles across nodePoolConfigs tuningConfig rejected",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{{
					Name:         "compute",
					TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-pp-1"}},
				}},
				NodePoolConfigs: []NodePoolConfigSpec{{
					Name:         "pool-rt",
					TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-pp-1"}, {Name: "cm-pp-2"}},
				}},
			},
			wantErr: "spec.nodePoolConfigs[0].tuningConfig resolves 2 PerformanceProfile",
		},
		{
			name: "separate groups each with one KubeletConfig and one PerformanceProfile plus MachineConfig/Tuned allowed",
			spec: HostedClusterUpgradeSpec{
				NodePoolGroups: []NodePoolGroupSpec{
					{
						Name:         "infra",
						Config:       &[]corev1.LocalObjectReference{{Name: "cm-mc-kc"}, {Name: "cm-mc-1"}},
						TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-pp-1"}, {Name: "cm-tuned"}},
					},
					{
						Name:         "compute",
						Config:       &[]corev1.LocalObjectReference{{Name: "cm-kc-2"}, {Name: "cm-mc-1"}},
						TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-pp-2"}, {Name: "cm-tuned"}},
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hcu := &HostedClusterUpgrade{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: ns},
				Spec:       tc.spec,
			}
			_, err := ValidateUpgradePlanConfigs(context.Background(), reader, hcu)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestComputePlanDigestsAndNilReaderGuards(t *testing.T) {
	ctx := context.Background()
	hcu := &HostedClusterUpgrade{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: "clusters"},
		Spec: HostedClusterUpgradeSpec{
			NodePoolGroups: []NodePoolGroupSpec{{
				Name:         "infra",
				Config:       &[]corev1.LocalObjectReference{{Name: "cm-terminating"}, {Name: "cm-missing"}},
				TuningConfig: &[]corev1.LocalObjectReference{{Name: "cm-tuning"}},
			}},
		},
	}

	if _, err := ValidateUpgradePlanConfigs(ctx, nil, hcu); err == nil {
		t.Fatal("ValidateUpgradePlanConfigs accepted nil reader")
	}
	if err := ValidateNodePoolConfigMembership(ctx, nil, hcu); err == nil {
		t.Fatal("ValidateNodePoolConfigMembership accepted nil reader")
	}
	if _, err := ComputePlanDigests(ctx, nil, hcu); err == nil {
		t.Fatal("ComputePlanDigests accepted nil reader")
	}

	now := metav1.Now()
	terminatingCM := makeImmutableCM("cm-terminating", "clusters", "uid-term", "config", "apiVersion: machineconfiguration.openshift.io/v1\nkind: KubeletConfig\nmetadata:\n  name: kc\n")
	terminatingCM.DeletionTimestamp = &now
	tuningCM := makeImmutableCM("cm-tuning", "clusters", "uid-tune", "tuning", "apiVersion: tuned.openshift.io/v1\nkind: Tuned\nmetadata:\n  name: t\n")

	reader := &fakeConfigReader{
		cms: map[string]*corev1.ConfigMap{
			"clusters/cm-terminating": terminatingCM,
			"clusters/cm-tuning":      tuningCM,
		},
	}

	digests, err := ComputePlanDigests(ctx, reader, hcu)
	if err != nil {
		t.Fatalf("ComputePlanDigests unexpected error: %v", err)
	}
	if got, want := digests["cm-terminating"], ConfigMapContentDigest(terminatingCM); got != want || got == "" {
		t.Fatalf("terminating ConfigMap digest = %q, want %q", got, want)
	}
	if got, want := digests["cm-tuning"], ConfigMapContentDigest(tuningCM); got != want || got == "" {
		t.Fatalf("tuning ConfigMap digest = %q, want %q", got, want)
	}
	if _, exists := digests["cm-missing"]; exists {
		t.Fatal("missing ConfigMap should be omitted from digests map")
	}

	reader.getErr = errors.New("apiserver unavailable")
	if _, err := ComputePlanDigests(ctx, reader, hcu); err == nil || !strings.Contains(err.Error(), "apiserver unavailable") {
		t.Fatalf("expected non-NotFound API error from ComputePlanDigests, got: %v", err)
	}
}

func TestMutableSourceConfigMapsAndSnapshotConfigMapNaming(t *testing.T) {
	mutableCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "workers-kubelet", Namespace: "clusters", UID: "uid-1"},
		Data: map[string]string{
			"config": "apiVersion: machineconfiguration.openshift.io/v1\nkind: KubeletConfig\nmetadata:\n  name: kc\n",
		},
	}
	if err := ValidateConfigMapPayload(mutableCM, false); err != nil {
		t.Fatalf("mutable source ConfigMap should be accepted: %v", err)
	}
	snapshotCM := mutableCM.DeepCopy()
	snapshotCM.Labels = map[string]string{ManagedConfigSnapshotLabel: "true"}
	if err := ValidateConfigMapPayload(snapshotCM, false); err == nil || !strings.Contains(err.Error(), ManagedConfigSnapshotLabel) {
		t.Fatalf("ValidateConfigMapPayload must reject HUC-managed snapshot ConfigMap, got: %v", err)
	}

	recreatedSameContent := mutableCM.DeepCopy()
	recreatedSameContent.UID = "uid-2"
	if ConfigMapContentDigest(mutableCM) != ConfigMapContentDigest(recreatedSameContent) {
		t.Fatal("ConfigMapContentDigest must depend only on payload content, not UID")
	}

	digest := ConfigMapContentDigest(mutableCM)
	nameA := SnapshotConfigMapName("cluster-a", "workers-kubelet", false, digest)
	nameB := SnapshotConfigMapName("cluster-b", "workers-kubelet", false, digest)
	if nameA == nameB {
		t.Fatalf("SnapshotConfigMapName failed to isolate clusters sharing source name: %s", nameA)
	}
	if len(nameA) > 63 {
		t.Fatalf("SnapshotConfigMapName length %d > 63: %s", len(nameA), nameA)
	}
	// Avoid duplicating cluster prefix when source ConfigMap already starts with "<cluster>-"
	prefixed := SnapshotConfigMapName("cluster-a", "cluster-a-np-kubeletconfig", false, digest)
	if strings.HasPrefix(prefixed, "cluster-a-cluster-a-") {
		t.Fatalf("SnapshotConfigMapName duplicated cluster prefix: %s", prefixed)
	}
	// Long names with dots/hyphens stay <= 63 chars and never leave "-.-huc-" or "--huc-"
	longSrc := strings.Repeat("long-segment.", 6) + "kubelet"
	longSnap := SnapshotConfigMapName("very-long-cluster-name-01", longSrc, false, digest)
	if len(longSnap) > 63 || strings.Contains(longSnap, ".-huc-") || strings.Contains(longSnap, "--huc-") {
		t.Fatalf("invalid truncated SnapshotConfigMapName (%d chars): %s", len(longSnap), longSnap)
	}
	// Role isolation between config and tuning snapshots
	if SnapshotConfigMapName("cluster-a", "shared", false, digest) == SnapshotConfigMapName("cluster-a", "shared", true, digest) {
		t.Fatal("SnapshotConfigMapName must isolate config vs tuning roles")
	}

	// ResolveNodePoolSnapshotConfig handles resolved, explicit clear, unmanaged, and missing digests
	empty := []corev1.LocalObjectReference{}
	spec := HostedClusterUpgradeSpec{
		NodePoolGroups: []NodePoolGroupSpec{{
			Name:         "az1",
			Config:       &[]corev1.LocalObjectReference{{Name: "workers-kubelet"}},
			TuningConfig: &empty,
		}},
	}
	cfg, tuning, ok := ResolveNodePoolSnapshotConfig("cluster-a", spec, "az1", "pool-0", map[string]string{"workers-kubelet": digest})
	if !ok || cfg == nil || len(*cfg) != 1 || (*cfg)[0].Name != nameA || tuning == nil || len(*tuning) != 0 {
		t.Fatalf("unexpected resolved snapshot config: ok=%v cfg=%v tuning=%v", ok, cfg, tuning)
	}
	missingCfg, _, okMissing := ResolveNodePoolSnapshotConfig("cluster-a", spec, "az1", "pool-0", map[string]string{})
	if okMissing || missingCfg == nil || (*missingCfg)[0].Name != "" {
		t.Fatalf("missing source digest must mark complete=false with empty sentinel: ok=%v cfg=%v", okMissing, missingCfg)
	}

	// ComputePlanHash certifies the converged target state and must not change when an
	// unused or already-passed spec.intermediateReleaseImage is added or cleared.
	specA := HostedClusterUpgradeSpec{
		TargetReleaseImage:       "quay.io/ocp:4.22.22-x86_64@sha256:" + strings.Repeat("2", 64),
		IntermediateReleaseImage: "quay.io/ocp:4.21.42-x86_64@sha256:" + strings.Repeat("1", 64),
		NodePoolGroups:           spec.NodePoolGroups,
	}
	specB := specA
	specB.IntermediateReleaseImage = ""
	if ComputePlanHash(specA, map[string]string{"workers-kubelet": digest}) != ComputePlanHash(specB, map[string]string{"workers-kubelet": digest}) {
		t.Fatal("ComputePlanHash must ignore transient spec.intermediateReleaseImage")
	}
	for _, cur := range []string{
		"quay.io/ocp:4.22.10-x86_64@sha256:" + strings.Repeat("a", 64),
		"quay.io/ocp:4.21.42-x86_64@sha256:" + strings.Repeat("1", 64),
		"quay.io/ocp:4.21.50-x86_64@sha256:" + strings.Repeat("b", 64),
		specA.TargetReleaseImage,
	} {
		if err := ValidateUpgradePath(cur, specA.TargetReleaseImage, specA.IntermediateReleaseImage, false); err != nil {
			t.Fatalf("ValidateUpgradePath(%q -> %q via %q) failed: %v", cur, specA.TargetReleaseImage, specA.IntermediateReleaseImage, err)
		}
	}
}
