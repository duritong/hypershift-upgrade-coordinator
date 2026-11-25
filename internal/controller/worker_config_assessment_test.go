package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func configAssessmentReconciler(t *testing.T, objects ...client.Object) *HostedClusterUpgradeReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	return &HostedClusterUpgradeReconciler{Client: c, APIReader: c}
}

func TestWorkerFailureDiagnosticsPrecedeReadiness(t *testing.T) {
	for _, tc := range []struct {
		typ, status, reason, want string
	}{
		{"ValidMachineConfig", "False", "ValidationFailed", "Invalid NodePool config"},
		{"ValidTuningConfig", "False", "ValidationFailed", "Invalid NodePool tuningConfig"},
		{"performance.operator.openshift.io/Degraded", "True", "Degraded", "NodePool performance profile degraded"},
		{"performance.operator.openshift.io/Progressing", "True", "Progressing", "Waiting for Node Tuning PerformanceProfile convergence"},
		{"UpdatingConfig", "True", "InplaceUpgradeFailed", "InPlace worker rollout failed"},
	} {
		for _, observed := range []int64{0, 1, 2} {
			t.Run(fmt.Sprintf("%s/observed-%d", tc.typ, observed), func(t *testing.T) {
				np := regressionNP("workers", "")
				np.SetGeneration(1)
				md := readyWorkerFixture(np, regressionImage("4.21.0"))
				np.SetGeneration(2) // Ready remains stale while config validation fails.
				md.SetGeneration(2)
				_ = unstructured.SetNestedField(np.Object, "4.20.0", "status", "version")
				_ = unstructured.SetNestedField(md.Object, "user-data-workers-old", "spec", "template", "spec", "bootstrap", "dataSecretName")
				condition := map[string]interface{}{"type": tc.typ, "status": tc.status, "reason": tc.reason, "message": "specific failure detail"}
				if observed > 0 {
					condition["observedGeneration"] = observed
				}
				conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
				conditions = append(conditions, condition)
				_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
				r := configAssessmentReconciler(t, np, md)
				a, err := r.assessWorker(context.Background(), np, "example", regressionImage("4.21.0"))
				if err != nil || a.complete || !strings.HasPrefix(a.reason, tc.want) {
					t.Fatalf("assessment=%+v err=%v, want %q", a, err, tc.want)
				}
			})
		}
	}
}

func TestWorkerPlanPendingReferencesHaveNoUpdatedNodes(t *testing.T) {
	for _, tuning := range []bool{false, true} {
		for _, clear := range []bool{false, true} {
			t.Run(fmt.Sprintf("tuning-%t/clear-%t", tuning, clear), func(t *testing.T) {
				hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
				np := regressionNP("workers", "default")
				md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
				field := "config"
				if tuning {
					field = "tuningConfig"
				}
				_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "old"}}, "spec", field)
				desired := []corev1.LocalObjectReference{{Name: "new"}}
				if clear {
					desired = []corev1.LocalObjectReference{}
				}
				group := upgradev1alpha1.NodePoolGroupSpec{Name: "default"}
				if tuning {
					group.TuningConfig = &desired
				} else {
					group.Config = &desired
				}
				hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{group}
				r := configAssessmentReconciler(t, np, md)
				a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
				if err != nil || a.complete || a.updated != 0 || a.total != 1 {
					t.Fatalf("pending config assessment=%+v err=%v", a, err)
				}
			})
		}
	}
}

func TestWorkerPlanRequiresNewRolloutHashAndBaseProof(t *testing.T) {
	for _, strategy := range []string{"Replace", "InPlace"} {
		for _, state := range []string{"unchanged", "missing", "new", "new but stale", "ordinary lock", "managed mirrors ordinary lock", "IDMS ignores stale lock baseline"} {
			t.Run(strategy+"/"+state, func(t *testing.T) {
				hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
				np := regressionNP("workers", "")
				np.SetGeneration(1)
				backing := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
				setTestAnnotation(np, workerCurrentRolloutConfig, "old-rollout")
				setTestAnnotation(backing, workerTargetRolloutConfig, "old-rollout-with-version")
				if strategy == "InPlace" {
					_ = unstructured.SetNestedField(np.Object, strategy, "spec", "management", "upgradeType")
					backing.SetGroupVersionKind(gvkMachineSet)
					setTestAnnotation(backing, workerCurrentConfig, "config-hash")
					setTestAnnotation(backing, workerTargetConfig, "config-hash")
				}
				hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{Name: np.GetName(), ConfigRollout: true, BaselineRolloutConfig: "old-rollout"}}
				wantComplete := false
				switch state {
				case "missing":
					setTestAnnotation(np, workerCurrentRolloutConfig, "")
				case "new", "new but stale":
					setTestAnnotation(np, workerCurrentRolloutConfig, "new-rollout")
					setTestAnnotation(backing, workerTargetRolloutConfig, "new-rollout-with-version")
					wantComplete = state == "new"
					if !wantComplete {
						np.SetGeneration(2)
					}
				case "ordinary lock", "managed mirrors ordinary lock":
					hcu.Status.NodePoolStatuses[0].ConfigRollout = false
					setTestAnnotation(np, workerLockOwner, string(hcu.UID))
					setTestAnnotation(np, workerLockRolloutConfig, "old-rollout")
					if state == "managed mirrors ordinary lock" {
						hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{}
					}
					wantComplete = true
				case "IDMS ignores stale lock baseline":
					hcu.Spec.ControlPlane.ImageContentSources = &[]upgradev1alpha1.ImageContentSource{}
					setTestAnnotation(np, workerLockOwner, string(hcu.UID))
					setTestAnnotation(np, workerLockRolloutConfig, "before-IDMS")
					// Only the durable status baseline proves this plan's intent.
					wantComplete = false
				}
				r := configAssessmentReconciler(t, np, backing)
				a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
				if err != nil || a.complete != wantComplete || (a.complete && a.updated != a.total) {
					t.Fatalf("assessment=%+v err=%v, complete want %t", a, err, wantComplete)
				}
				if (state == "unchanged" || state == "missing") && a.updated != 0 {
					t.Fatalf("unpropagated config reported updated nodes: %+v", a)
				}
			})
		}
	}
}

func setTestAnnotation(obj *unstructured.Unstructured, key, value string) {
	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[key] = value
	obj.SetAnnotations(annotations)
}

func setConfigTestPopulation(np, backing *unstructured.Unstructured, count int64) {
	_ = unstructured.SetNestedField(np.Object, count, "status", "replicas")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"ocpVersion": "4.21.0", "readyNodeCount": count}}, "status", "nodesInfo", "nodeVersions")
	_ = unstructured.SetNestedField(backing.Object, count, "spec", "replicas")
	for _, field := range []string{"replicas", "readyReplicas", "availableReplicas", "updatedReplicas"} {
		_ = unstructured.SetNestedField(backing.Object, count, "status", field)
	}
}

func TestInPlaceConfigProgressUsesActualTarget(t *testing.T) {
	for _, tc := range []struct {
		name, current, target, rollout, progress string
		want                                     int32
	}{
		{"partial", "config-hash", "new-hash", "new-rollout-with-version", "Upgraded: 1", 1},
		{"guest complete NP stale", "new-hash", "new-hash", "new-rollout-with-version", "Upgraded: 1", 3},
		{"no config target", "config-hash", "", "new-rollout-with-version", "Upgraded: 3", 0},
		{"no rollout propagation", "config-hash", "config-hash", "old-rollout-with-version", "Upgraded: 3", 0},
		{"missing rollout target", "config-hash", "config-hash", "", "Upgraded: 3", 0},
		{"no in-progress marker", "new-hash", "new-hash", "new-rollout-with-version", "Upgraded: 3", 0},
		{"stale progress message", "config-hash", "new-hash", "new-rollout-with-version", "Upgraded: 2", 0},
		{"invalid count", "config-hash", "new-hash", "new-rollout-with-version", "Upgraded: 4", 0},
		{"malformed count", "config-hash", "new-hash", "new-rollout-with-version", "Upgraded: unknown", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			np := regressionNP("workers", "")
			ms := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			ms.SetGroupVersionKind(gvkMachineSet)
			_ = unstructured.SetNestedField(np.Object, "InPlace", "spec", "management", "upgradeType")
			setConfigTestPopulation(np, ms, 3)
			setTestAnnotation(np, workerCurrentRolloutConfig, "old-rollout")
			if tc.name != "no in-progress marker" {
				setTestAnnotation(np, workerInProgressRolloutConfig, "new-rollout-with-version")
			}
			setTestAnnotation(ms, workerCurrentConfig, tc.current)
			setTestAnnotation(ms, workerTargetConfig, tc.target)
			setTestAnnotation(ms, workerTargetRolloutConfig, tc.rollout)
			reportedTarget := tc.target
			if tc.name == "stale progress message" {
				reportedTarget = "previous-hash"
			}
			setTestAnnotation(ms, workerInPlaceUpgradeTrue, "Nodepool update in progress. Target Config version: "+reportedTarget+". Total Nodes: 3. "+tc.progress)
			_ = unstructured.SetNestedField(ms.Object, "user-data-workers-new-hash", "spec", "template", "spec", "bootstrap", "dataSecretName")
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{Name: np.GetName(), ConfigRollout: true, BaselineRolloutConfig: "old-rollout"}}
			r := configAssessmentReconciler(t, np, ms)
			a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
			if err != nil || a.complete || a.updated != tc.want || a.total != 3 {
				t.Fatalf("assessment=%+v err=%v, updated want %d", a, err, tc.want)
			}
		})
	}
}

func TestReplaceConfigProgressExcludesOldRevision(t *testing.T) {
	for _, state := range []string{"partial", "missing child", "stale child", "wrong bootstrap", "old revision", "no propagation"} {
		t.Run(state, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			np := regressionNP("workers", "")
			md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			setConfigTestPopulation(np, md, 3)
			setTestAnnotation(np, workerCurrentRolloutConfig, "old-rollout")
			setTestAnnotation(np, workerInProgressRolloutConfig, "new-rollout-with-version")
			setTestAnnotation(md, workerDeploymentRevision, "2")
			setTestAnnotation(md, workerTargetRolloutConfig, "new-rollout-with-version")
			old := readyChildMachineSet(md, "1")
			_ = unstructured.SetNestedField(md.Object, "user-data-workers-new-hash", "spec", "template", "spec", "bootstrap", "dataSecretName")
			current := readyChildMachineSet(md, "2")
			_ = unstructured.SetNestedField(current.Object, int64(1), "status", "availableReplicas")
			_ = unstructured.SetNestedField(md.Object, int64(1), "status", "updatedReplicas")
			objects := []client.Object{np, md, old, current}
			want := int32(0)
			switch state {
			case "partial":
				want = 1
			case "missing child":
				objects = objects[:3]
			case "stale child":
				current.SetGeneration(4)
			case "wrong bootstrap":
				_ = unstructured.SetNestedField(current.Object, "user-data-workers-config-hash", "spec", "template", "spec", "bootstrap", "dataSecretName")
			case "old revision":
				setTestAnnotation(current, workerDeploymentRevision, "1")
			case "no propagation":
				setTestAnnotation(md, workerTargetRolloutConfig, "old-rollout-with-version")
			}
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{Name: np.GetName(), ConfigRollout: true, BaselineRolloutConfig: "old-rollout"}}
			r := configAssessmentReconciler(t, objects...)
			a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
			if err != nil || a.complete || a.updated != want || a.total != 3 {
				t.Fatalf("assessment=%+v err=%v, updated want %d", a, err, want)
			}
		})
	}
}

func TestWorkerRolloutLockSnapshotRequiresQuiescence(t *testing.T) {
	for _, quiescent := range []bool{false, true} {
		t.Run(fmt.Sprintf("quiescent-%t", quiescent), func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingControlPlane)
			hc := regressionHC("4.21.0")
			hc.SetUID("hc-uid")
			hc.SetGeneration(1)
			np := regressionNP("workers", "")
			np.SetGeneration(1)
			md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			setTestAnnotation(np, workerCurrentRolloutConfig, "rollout-baseline")
			setTestAnnotation(np, workerLockRolloutConfig, "stale-snapshot")
			if !quiescent {
				np.SetGeneration(2)
			}
			r := configAssessmentReconciler(t, hcu, hc, np, md)
			if err := r.acquireWorkerLock(context.Background(), hcu, hc, np, nil); err != nil {
				t.Fatal(err)
			}
			stored := &unstructured.Unstructured{}
			stored.SetGroupVersionKind(gvkNP)
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(np), stored); err != nil {
				t.Fatal(err)
			}
			want := ""
			if quiescent {
				want = "rollout-baseline"
			}
			if got := stored.GetAnnotations()[workerLockRolloutConfig]; got != want {
				t.Fatalf("quiescent=%t, stored baseline=%q, want %q", quiescent, got, want)
			}
		})
	}
}

func TestWorkerPlanSysctlOnlyTuningConfigRollout(t *testing.T) {
	for _, tc := range []struct {
		name         string
		wantComplete bool
		wantUpdated  int32
		wantReason   string
	}{
		{"missing ValidTuningConfig", false, 0, "Waiting for ValidTuningConfig condition on current generation"},
		{"stale ValidTuningConfig", false, 0, "Waiting for ValidTuningConfig condition on current generation"},
		{"Ready and UpdatingConfig lag generation", false, 0, ""},
		{"UpdatingConfig True on current generation", false, 0, ""},
		{"converged on current generation", true, 3, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			tuned := []corev1.LocalObjectReference{{Name: "sysctl-tuned"}}
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", TuningConfig: &tuned}}
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
				Name:                  "workers",
				ConfigRollout:         true,
				BaselineRolloutConfig: "",
			}}
			np := regressionNP("workers", "default")
			np.SetGeneration(2)
			md := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			setConfigTestPopulation(np, md, 3)
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "sysctl-tuned"}}, "spec", "tuningConfig")
			setTestAnnotation(np, workerCurrentRolloutConfig, "unchanged-rollout")
			setTestAnnotation(md, workerTargetRolloutConfig, "unchanged-rollout-with-version")
			conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
			switch tc.name {
			case "stale ValidTuningConfig":
				conditions = append(conditions, map[string]interface{}{
					"type":               "ValidTuningConfig",
					"status":             "True",
					"observedGeneration": int64(1),
					"reason":             "AsExpected",
				})
			case "Ready and UpdatingConfig lag generation":
				for _, item := range conditions {
					c, _ := item.(map[string]interface{})
					if c["type"] == "Ready" || c["type"] == "UpdatingConfig" {
						c["observedGeneration"] = int64(1)
					}
				}
				conditions = append(conditions, map[string]interface{}{
					"type":               "ValidTuningConfig",
					"status":             "True",
					"observedGeneration": int64(2),
					"reason":             "AsExpected",
				})
			case "UpdatingConfig True on current generation":
				for _, item := range conditions {
					c, _ := item.(map[string]interface{})
					if c["type"] == "UpdatingConfig" {
						c["status"] = "True"
					}
				}
				conditions = append(conditions, map[string]interface{}{
					"type":               "ValidTuningConfig",
					"status":             "True",
					"observedGeneration": int64(2),
					"reason":             "AsExpected",
				})
			case "converged on current generation":
				conditions = append(conditions, map[string]interface{}{
					"type":               "ValidTuningConfig",
					"status":             "True",
					"observedGeneration": int64(2),
					"reason":             "AsExpected",
				})
			}
			_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
			r := configAssessmentReconciler(t, np, md)
			a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
			if err != nil || a.complete != tc.wantComplete || a.updated != tc.wantUpdated || a.total != 3 {
				t.Fatalf("assessment=%+v err=%v, want complete=%t updated=%d total=3", a, err, tc.wantComplete, tc.wantUpdated)
			}
			if tc.wantReason != "" && a.reason != tc.wantReason {
				t.Fatalf("reason=%q, want %q", a.reason, tc.wantReason)
			}
		})
	}
}

func TestWorkerPlanPerPoolConfigRolloutWithoutBaselineTracksInProgress(t *testing.T) {
	for _, state := range []string{"pre-reconcile", "in-progress", "converged"} {
		t.Run(state, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			cfg := []corev1.LocalObjectReference{{Name: "kubelet-cfg"}}
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", Config: &cfg}}
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
				Name:                  "workers",
				ConfigRollout:         true,
				BaselineRolloutConfig: "",
			}}
			np := regressionNP("workers", "default")
			np.SetGeneration(1)
			ms := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			ms.SetGroupVersionKind(gvkMachineSet)
			_ = unstructured.SetNestedField(np.Object, "InPlace", "spec", "management", "upgradeType")
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "kubelet-cfg"}}, "spec", "config")
			setConfigTestPopulation(np, ms, 3)
			setTestAnnotation(np, workerCurrentRolloutConfig, "old-rollout")
			setTestAnnotation(ms, workerCurrentConfig, "config-hash")
			setTestAnnotation(ms, workerTargetConfig, "config-hash")
			setTestAnnotation(ms, workerTargetRolloutConfig, "old-rollout-with-version")
			wantComplete := false
			wantUpdated := int32(0)
			switch state {
			case "pre-reconcile":
				np.SetGeneration(2)
			case "in-progress":
				np.SetGeneration(2)
				setTestAnnotation(np, workerInProgressRolloutConfig, "new-rollout-with-version")
				setTestAnnotation(ms, workerTargetRolloutConfig, "new-rollout-with-version")
				setTestAnnotation(ms, workerTargetConfig, "new-hash")
				setTestAnnotation(ms, workerInPlaceUpgradeTrue, "Nodepool update in progress. Target Config version: new-hash. Total Nodes: 3. Upgraded: 2")
				_ = unstructured.SetNestedField(ms.Object, "user-data-workers-new-hash", "spec", "template", "spec", "bootstrap", "dataSecretName")
				wantUpdated = 2
			case "converged":
				wantComplete = true
				wantUpdated = 3
			}
			r := configAssessmentReconciler(t, np, ms)
			a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
			if err != nil || a.complete != wantComplete || a.updated != wantUpdated || a.total != 3 {
				t.Fatalf("assessment=%+v err=%v, want complete=%t updated=%d total=3", a, err, wantComplete, wantUpdated)
			}
		})
	}
}

func TestPerformanceProfileTuningRequiresAvailableAndReportsLiveProgress(t *testing.T) {
	const perfPayload = "apiVersion: performance.openshift.io/v2\nkind: PerformanceProfile\nmetadata:\n  name: workers\n"
	for _, state := range []string{"before-nto-status", "progressing-with-partial-nodes", "available-fresh"} {
		t.Run(state, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			tuning := []corev1.LocalObjectReference{{Name: "perf-cm"}}
			hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "default", TuningConfig: &tuning}}
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
				Name:          "workers",
				ConfigRollout: true,
			}}
			immutable := true
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "perf-cm"},
				Immutable:  &immutable,
				Data:       map[string]string{"tuning": perfPayload},
			}
			np := regressionNP("workers", "default")
			np.SetGeneration(2)
			ms := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
			ms.SetGroupVersionKind(gvkMachineSet)
			_ = unstructured.SetNestedField(np.Object, "InPlace", "spec", "management", "upgradeType")
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{map[string]interface{}{"name": "perf-cm"}}, "spec", "tuningConfig")
			setConfigTestPopulation(np, ms, 3)
			setTestAnnotation(np, workerCurrentRolloutConfig, "rollout-v1")
			setTestAnnotation(ms, workerCurrentConfig, "config-hash")
			setTestAnnotation(ms, workerTargetConfig, "config-hash")
			setTestAnnotation(ms, workerTargetRolloutConfig, "rollout-v1-ver")

			conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
			conditions = append(conditions, map[string]interface{}{
				"type":               "ValidTuningConfig",
				"status":             "True",
				"observedGeneration": int64(2),
			})

			wantComplete := false
			wantUpdated := int32(0)
			switch state {
			case "before-nto-status":
				// ValidTuningConfig=True, Ready=True, UpdatingConfig=False all at gen 2,
				// but NTO has not created PerformanceProfile status/MachineConfig yet!
				wantComplete = false
				wantUpdated = 3 // base ready before NTO starts rollout, but complete MUST be false!
			case "progressing-with-partial-nodes":
				setTestAnnotation(np, workerInProgressRolloutConfig, "rollout-v2-ver")
				setTestAnnotation(ms, workerTargetRolloutConfig, "rollout-v2-ver")
				setTestAnnotation(ms, workerTargetConfig, "perf-hash")
				setTestAnnotation(ms, workerInPlaceUpgradeTrue, "Nodepool update in progress. Target Config version: perf-hash. Total Nodes: 3. Upgraded: 2")
				_ = unstructured.SetNestedField(ms.Object, "user-data-workers-perf-hash", "spec", "template", "spec", "bootstrap", "dataSecretName")
				conditions = append(conditions, map[string]interface{}{
					"type":               "performance.operator.openshift.io/Progressing",
					"status":             "True",
					"observedGeneration": int64(2),
				})
				wantComplete = false
				wantUpdated = 2
			case "available-fresh":
				conditions = append(conditions, map[string]interface{}{
					"type":               "performance.operator.openshift.io/Available",
					"status":             "True",
					"observedGeneration": int64(2),
				})
				wantComplete = true
				wantUpdated = 3
			}
			_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
			r := configAssessmentReconciler(t, np, ms, cm)
			a, err := r.assessWorkerForPlan(context.Background(), hcu, np)
			if err != nil || a.complete != wantComplete || a.total != 3 {
				t.Fatalf("assessment=%+v err=%v, want complete=%t total=3", a, err, wantComplete)
			}
			if state == "before-nto-status" && !strings.Contains(a.reason, "PerformanceProfile Available") {
				t.Fatalf("reason=%q, want PerformanceProfile Available wait", a.reason)
			}
			if state != "before-nto-status" && a.updated != wantUpdated {
				t.Fatalf("updated=%d, want %d (assessment=%+v)", a.updated, wantUpdated, a)
			}
		})
	}
}

func TestInPlaceFinalNodeCompletionWindowPreservesUpdatedCount(t *testing.T) {
	np := regressionNP("workers", "")
	np.SetGeneration(2)
	ms := readyWorkerFixture(np, regressionImage("4.21.0"))
	ms.SetGroupVersionKind(gvkMachineSet)
	_ = unstructured.SetNestedField(np.Object, "InPlace", "spec", "management", "upgradeType")
	_ = unstructured.SetNestedField(np.Object, int64(3), "spec", "replicas")
	_ = unstructured.SetNestedField(np.Object, int64(3), "status", "replicas")
	// HCCO finished all 3 nodes (currentConfig == targetConfig == config-hash),
	// but nodesInfo.nodeVersions still shows only 2 at 4.21.0 and Ready lags at gen 1!
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{
		map[string]interface{}{"ocpVersion": "4.21.0", "readyNodeCount": int64(2)},
		map[string]interface{}{"ocpVersion": "4.20.0", "readyNodeCount": int64(1)},
	}, "status", "nodesInfo", "nodeVersions")
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		if c["type"] == "Ready" {
			c["observedGeneration"] = int64(1)
		}
	}
	_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
	_ = unstructured.SetNestedField(ms.Object, int64(3), "spec", "replicas")
	for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
		_ = unstructured.SetNestedField(ms.Object, int64(3), "status", field)
	}
	setTestAnnotation(ms, workerCurrentConfig, "config-hash")
	setTestAnnotation(ms, workerTargetConfig, "config-hash")

	r := configAssessmentReconciler(t, np, ms)
	a, err := r.assessWorker(context.Background(), np, "example", regressionImage("4.21.0"))
	if err != nil || a.complete || a.updated != 3 {
		t.Fatalf("assessment=%+v err=%v, want complete=false updated=3 (no regression to 2)", a, err)
	}
}
