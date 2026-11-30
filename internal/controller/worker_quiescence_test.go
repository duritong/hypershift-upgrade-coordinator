package controller

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestWorkerPrerequisiteRequiresQuiescenceAfterLock(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	hcu.UID = "upgrade"
	np := regressionNP("workers", "")
	np.SetGeneration(5)
	md := readyWorkerFixture(np, regressionImage("4.20.0"))
	c := &regressionClient{objects: []client.Object{np, md}}
	addReadyCP(c, regressionHC("4.21.0"))
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: workerSource(c, hcu)}
	if err := r.WorkerPrerequisite(context.Background(), hcu); err != nil {
		t.Fatal(err)
	}
	if err := r.lockClusterNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(np), np); err != nil {
		t.Fatal(err)
	}
	np.SetGeneration(6) // API server's pause-only spec write.
	if err := c.store(np); err != nil {
		t.Fatal(err)
	}
	if err := r.WorkerPrerequisite(context.Background(), hcu); err != nil {
		t.Fatalf("known pending lock mistaken for rollout: %v", err)
	}
	for _, defect := range []string{"config", "platform", "CAPI", "external spec"} {
		t.Run(defect, func(t *testing.T) {
			pool, backing := np.DeepCopy(), md.DeepCopy()
			switch defect {
			case "config":
				_ = unstructured.SetNestedSlice(pool.Object, []interface{}{map[string]interface{}{"type": "UpdatingConfig", "status": "True", "observedGeneration": int64(5)}}, "status", "conditions")
			case "platform":
				conditions, _, _ := unstructured.NestedSlice(pool.Object, "status", "conditions")
				conditions = append(conditions, map[string]interface{}{"type": "UpdatingPlatformMachineTemplate", "status": "True"})
				_ = unstructured.SetNestedSlice(pool.Object, conditions, "status", "conditions")
			case "CAPI":
				backing.SetGeneration(2)
			case "external spec":
				pool.SetGeneration(7)
			}
			c.objects = []client.Object{pool, backing}
			if err := r.WorkerPrerequisite(context.Background(), hcu); err == nil {
				t.Fatal("accepted nonquiescent locked pool")
			}
		})
	}
}

func TestWorkerDynamicEnrollmentLocksQuiescentPools(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
	hcu.UID = "upgrade"
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "first"}}
	a, later := regressionNP("a", "first"), regressionNP("later", "")
	mdA := readyWorkerFixture(a, regressionImage("4.20.0"))
	mdLater := readyWorkerFixture(later, regressionImage("4.20.0"))
	c := &regressionClient{objects: []client.Object{a, later, mdA, mdLater}}
	addReadyCP(c, regressionHC("4.21.0"))
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: workerSource(c, hcu)}
	if _, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(later), later); err != nil {
		t.Fatal(err)
	}
	if later.GetAnnotations()[workerLockOwner] != string(hcu.UID) {
		t.Fatal("new waiting pool not locked before starting another group")
	}
}

func TestWorkerExternalRolloutBlocksNewWorkAcrossGroups(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
	hcu.UID = "upgrade"
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{{Name: "first"}}
	a, external := regressionNP("a", "first"), regressionNP("external", "")
	md := readyWorkerFixture(a, regressionImage("4.20.0"))
	_ = unstructured.SetNestedField(external.Object, regressionImage("4.20.1"), "spec", "release", "image")
	_ = unstructured.SetNestedSlice(external.Object, []interface{}{map[string]interface{}{"type": "UpdatingVersion", "status": "True"}}, "status", "conditions")
	c := &regressionClient{objects: []client.Object{a, external, md}}
	addReadyCP(c, regressionHC("4.21.0"))
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: workerSource(c, hcu)}
	if _, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(a), a); err != nil {
		t.Fatal(err)
	}
	image, _, _ := unstructured.NestedString(a.Object, "spec", "release", "image")
	if image == hcu.Spec.TargetReleaseImage {
		t.Fatal("started earlier group while externally enrolled pool was running")
	}
	status := hcu.Status.NodePoolStatuses[1]
	if status.Phase != "Blocked" || len(status.Blockers) == 0 {
		t.Fatalf("external work disguised as waiting: %+v", status)
	}
}

func TestWorkerKnownRolloutWithExternalSpecChangeBlocksNewWork(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
	hcu.Spec.RolloutPolicy = &upgradev1alpha1.RolloutPolicySpec{MaxParallelNodePools: 2}
	a, b := regressionNP("a", ""), regressionNP("b", "")
	hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{Name: "a", Phase: "Upgrading", TargetReleaseImage: hcu.Spec.TargetReleaseImage}}
	c := &regressionClient{objects: append([]client.Object{a}, quiescentWorkerFixtures(b)...)}
	addReadyCP(c, regressionHC("4.21.0"))
	r := &HostedClusterUpgradeReconciler{Client: c, APIReader: workerSource(c, hcu)}
	if _, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
		t.Fatal(err)
	}
	for _, pool := range []*unstructured.Unstructured{a, b} {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(pool), pool); err != nil {
			t.Fatal(err)
		}
		image, _, _ := unstructured.NestedString(pool.Object, "spec", "release", "image")
		if image == hcu.Spec.TargetReleaseImage {
			t.Fatal("overwrote outstanding incompatible work or started another pool")
		}
	}
	if hcu.Status.NodePoolStatuses[0].TargetReleaseImage != hcu.Spec.TargetReleaseImage {
		t.Fatal("lost recorded coordinator target")
	}
}

func TestOwnedLockCanHoldPendingConfiguration(t *testing.T) {
	for _, propagated := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "delegated"}[propagated], func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhaseUpgradingNodePools)
			hcu.UID = "upgrade"
			np := regressionNP("workers", "")
			np.SetGeneration(3)
			md := readyWorkerFixture(np, regressionImage("4.20.0"))
			c := &regressionClient{objects: []client.Object{np, md}}
			addReadyCP(c, regressionHC("4.21.0"))
			r := &HostedClusterUpgradeReconciler{Client: c, APIReader: workerSource(c, hcu), GuestAccess: legacyGuest(c, hcu, nil)}
			if err := r.lockClusterNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(np), np); err != nil {
				t.Fatal(err)
			}
			np.SetGeneration(4)
			conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
			for _, item := range conditions {
				condition := item.(map[string]interface{})
				if condition["type"] == "UpdatingConfig" {
					condition["status"] = "True"
				}
			}
			_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
			if err := c.store(np); err != nil {
				t.Fatal(err)
			}
			if propagated {
				_ = unstructured.SetNestedField(md.Object, "user-data-workers-new-config", "spec", "template", "spec", "bootstrap", "dataSecretName")
				if err := c.store(md); err != nil {
					t.Fatal(err)
				}
			}
			err := r.WorkerPrerequisite(context.Background(), hcu)
			if (err != nil) != propagated {
				t.Fatalf("pending/delegated classification wrong: propagated=%t err=%v", propagated, err)
			}
			if !propagated {
				if _, _, err := r.reconcileNodePools(context.Background(), hcu, regressionHC("4.21.0")); err != nil {
					t.Fatal(err)
				}
				if hcu.Status.NodePoolStatuses[0].Phase != "Upgrading" {
					t.Fatalf("own lock stranded pending config: %+v", hcu.Status.NodePoolStatuses)
				}
			}
		})
	}
}

// Reproduces user-reported scenario: nodes are being added to a NodePool (2 -> 3)
// and the 3rd Machine is stuck (WaitingForNodeRef / WaitingForInfrastructure).
// HUC must surface the exact stuck Machine, replica progress, and NodeBlockersSummary
// on HostedClusterUpgrade.Status (not hide it as a log-only Reconcile error), and
// transition cleanly once the 3rd node becomes Ready.
func TestStuckNodePoolScaleUpSurfacesDetailedStatusInPreflightAndCP(t *testing.T) {
	for _, startPhase := range []upgradev1alpha1.UpgradePhase{
		upgradev1alpha1.PhasePreflightChecks,
		upgradev1alpha1.PhaseUpgradingControlPlane,
	} {
		t.Run(string(startPhase), func(t *testing.T) {
			f := newUpgradeFlow(t, false, "InPlace", 1, 1)
			if startPhase == upgradev1alpha1.PhaseUpgradingControlPlane {
				hcu := f.hcu()
				hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingControlPlane
				f.publish(hcu)
			}

			// Scale pool-0 from 1 -> 3 replicas, with 2 ready and 1 stuck provisioning (WaitingForNodeRef).
			np := f.object("NodePool", "pool-0")
			_ = unstructured.SetNestedField(np.Object, int64(3), "spec", "replicas")
			_ = unstructured.SetNestedField(np.Object, int64(3), "status", "replicas")
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{
				map[string]interface{}{"ocpVersion": "4.20.0", "readyNodeCount": int64(2), "unreadyNodeCount": int64(1)},
			}, "status", "nodesInfo", "nodeVersions")
			conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
			conditions = append(conditions,
				map[string]interface{}{
					"type":               "AllMachinesReady",
					"status":             "False",
					"reason":             "WaitingForInfrastructure",
					"message":            "1 of 3 machines are not ready\nMachine pool-0-abc: WaitingForInfrastructure",
					"observedGeneration": np.GetGeneration(),
				},
				map[string]interface{}{
					"type":               "AllNodesHealthy",
					"status":             "False",
					"reason":             "WaitingForNodeRef",
					"message":            "1 of 3 machines are not healthy\nMachine pool-0-abc: WaitingForNodeRef",
					"observedGeneration": np.GetGeneration(),
				},
			)
			_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
			f.publish(np)

			ms := &unstructured.Unstructured{}
			ms.SetGroupVersionKind(gvkMachineSet)
			f.get(ms, "clusters-example", "pool-0")
			_ = unstructured.SetNestedField(ms.Object, int64(3), "spec", "replicas")
			_ = unstructured.SetNestedField(ms.Object, int64(3), "status", "replicas")
			_ = unstructured.SetNestedField(ms.Object, int64(2), "status", "readyReplicas")
			_ = unstructured.SetNestedField(ms.Object, int64(2), "status", "availableReplicas")
			f.publish(ms)

			if startPhase == upgradev1alpha1.PhasePreflightChecks {
				f.step() // "" -> Idle -> PreflightChecks
			}
			res := f.step() // Evaluates PreflightChecks / UpgradingControlPlane (must NOT return reconcile error!)
			if res.RequeueAfter == 0 {
				t.Fatal("expected positive RequeueAfter while waiting on stuck scale-up")
			}

			got := f.hcu()
			if got.Status.Phase != startPhase {
				t.Fatalf("phase = %s, want %s (status=%+v)", got.Status.Phase, startPhase, got.Status)
			}
			// Verify all `oc get hostedclusterupgrade` columns are populated with actionable details:
			if got.Status.AggregatedNodeStatus.Total != 3 || got.Status.AggregatedNodeStatus.Updated != 0 {
				t.Fatalf("AggregatedNodeStatus = %+v, want Total=3 Updated=0", got.Status.AggregatedNodeStatus)
			}
			if got.Status.NodeBlockersSummary != "1/1 pools blocked" {
				t.Fatalf("NodeBlockersSummary = %q, want '1/1 pools blocked'", got.Status.NodeBlockersSummary)
			}
			for _, needle := range []string{
				"Waiting for worker NodePool quiescence",
				`NodePool "pool-0" (2/3 ready)`,
				"ready: 2/3",
				"Machine pool-0-abc",
				"WaitingForInfrastructure",
			} {
				if !strings.Contains(got.Status.Message, needle) {
					t.Fatalf("Status.Message %q missing %q", got.Status.Message, needle)
				}
			}
			if len(got.Status.NodePoolStatuses) != 1 || got.Status.NodePoolStatuses[0].Phase != "Blocked" || len(got.Status.NodePoolStatuses[0].Blockers) == 0 {
				t.Fatalf("NodePoolStatuses did not record blocked scale-up detail: %+v", got.Status.NodePoolStatuses)
			}

			// Now the 3rd node finishes joining -> quiescence passes, blockers clear, and CP rollout proceeds!
			np = f.object("NodePool", "pool-0")
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{
				map[string]interface{}{"ocpVersion": "4.20.0", "readyNodeCount": int64(3), "unreadyNodeCount": int64(0)},
			}, "status", "nodesInfo", "nodeVersions")
			_ = unstructured.SetNestedSlice(np.Object, []interface{}{
				map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": np.GetGeneration()},
				map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": np.GetGeneration()},
				map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": np.GetGeneration()},
			}, "status", "conditions")
			f.publish(np)
			f.get(ms, "clusters-example", "pool-0")
			_ = unstructured.SetNestedField(ms.Object, int64(3), "status", "readyReplicas")
			_ = unstructured.SetNestedField(ms.Object, int64(3), "status", "availableReplicas")
			f.publish(ms)

			f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
			if f.hcu().Status.NodeBlockersSummary != "None" {
				t.Fatalf("NodeBlockersSummary = %q after recovery, want 'None'", f.hcu().Status.NodeBlockersSummary)
			}
		})
	}
}

func TestTerminalMachineInfrastructureFailureMarksUpgradeBlocked(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedField(np.Object, int64(3), "spec", "replicas")
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	conditions = append(conditions, map[string]interface{}{
		"type":               "AllMachinesReady",
		"status":             "False",
		"reason":             "InfrastructureFailure",
		"message":            "1 of 3 machines are not ready\nMachine pool-0-99: InstanceProvisionFailed: Quota exceeded for vCPU",
		"observedGeneration": np.GetGeneration(),
	})
	_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
	f.publish(np)

	md := &unstructured.Unstructured{}
	md.SetGroupVersionKind(gvkMachineDeployment)
	f.get(md, "clusters-example", "pool-0")
	_ = unstructured.SetNestedField(md.Object, int64(3), "spec", "replicas")
	_ = unstructured.SetNestedField(md.Object, int64(3), "status", "replicas")
	_ = unstructured.SetNestedField(md.Object, int64(2), "status", "readyReplicas")
	_ = unstructured.SetNestedField(md.Object, int64(2), "status", "availableReplicas")
	_ = unstructured.SetNestedField(md.Object, int64(3), "status", "updatedReplicas")
	f.publish(md)

	f.step() // "" -> Idle -> PreflightChecks
	f.step() // PreflightChecks -> Blocked on terminal InfrastructureFailure

	got := f.hcu()
	if got.Status.Phase != upgradev1alpha1.PhaseBlocked {
		t.Fatalf("phase = %s, want Blocked on terminal InfrastructureFailure (msg=%s)", got.Status.Phase, got.Status.Message)
	}
	if !strings.Contains(got.Status.Message, "InstanceProvisionFailed: Quota exceeded for vCPU") {
		t.Fatalf("Status.Message %q missing provider failure detail", got.Status.Message)
	}
	if got.Status.NodeBlockersSummary != "1/1 pools blocked" {
		t.Fatalf("NodeBlockersSummary = %q, want '1/1 pools blocked'", got.Status.NodeBlockersSummary)
	}
}

func TestStuckScaleUpDuringUpgradingNodePoolsSurfacesMachineDetail(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 2, 1)
	for i, grp := range []string{"first", "second"} {
		np := f.object("NodePool", "pool-"+string(rune('0'+i)))
		np.SetLabels(map[string]string{"upgrade.huc.0xshift.dev/group": grp})
		f.publish(np)
	}
	hcu := f.hcu()
	hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
	cm := testImmutableConfigMap("kc-v2", "clusters", "config", validKubeletPayload("kc-v2", "300Mi"))
	createCM(f, cm)
	hcu.Spec.NodePoolGroups = []upgradev1alpha1.NodePoolGroupSpec{
		{Name: "first", Config: &[]corev1.LocalObjectReference{{Name: "kc-v2"}}},
		{Name: "second", Config: &[]corev1.LocalObjectReference{{Name: "kc-v2"}}},
	}
	f.publish(hcu)
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)

	// Scale up pool-1 externally while in UpgradingNodePools, with new machine stuck!
	np1 := f.object("NodePool", "pool-1")
	_ = unstructured.SetNestedField(np1.Object, int64(2), "spec", "replicas")
	conditions, _, _ := unstructured.NestedSlice(np1.Object, "status", "conditions")
	conditions = append(conditions, map[string]interface{}{
		"type":    "AllNodesHealthy",
		"status":  "False",
		"reason":  "WaitingForNodeRef",
		"message": "1 of 2 machines are not healthy\nMachine pool-1-stuck: WaitingForNodeRef",
	})
	_ = unstructured.SetNestedSlice(np1.Object, conditions, "status", "conditions")
	f.publish(np1)

	f.step()
	got := f.hcu()
	if !strings.Contains(got.Status.Message, "Machine pool-1-stuck: WaitingForNodeRef") {
		t.Fatalf("UpgradingNodePools Status.Message %q missing stuck Machine detail", got.Status.Message)
	}
}

// P1 #1: ReachedIgnitionEndpoint=False is normal on 0-replica pools and during Replace VM boots;
// it must NOT flip HostedClusterUpgrade to PhaseBlocked or render "<nil>" on omitted messages.
func TestZeroReplicaAndReplaceBootWithIgnitionNotReachedDoNotBlock(t *testing.T) {
	t.Run("zero-replica pool completes with ReachedIgnitionEndpoint=False", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "Replace", 1, 1)
		hcu := f.hcu()
		hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
		f.publish(hcu)

		np := f.object("NodePool", "pool-0")
		_ = unstructured.SetNestedField(np.Object, int64(0), "spec", "replicas")
		_ = unstructured.SetNestedField(np.Object, int64(0), "status", "replicas")
		unstructured.RemoveNestedField(np.Object, "status", "nodesInfo")
		conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
		conditions = append(conditions, map[string]interface{}{
			"type":   "ReachedIgnitionEndpoint",
			"status": "False",
			"reason": "ignitionNotReached",
		})
		_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
		f.publish(np)

		md := &unstructured.Unstructured{}
		md.SetGroupVersionKind(gvkMachineDeployment)
		f.get(md, "clusters-example", "pool-0")
		_ = unstructured.SetNestedField(md.Object, int64(0), "spec", "replicas")
		for _, field := range []string{"replicas", "readyReplicas", "availableReplicas", "updatedReplicas"} {
			_ = unstructured.SetNestedField(md.Object, int64(0), "status", field)
		}
		f.publish(md)

		f.until(upgradev1alpha1.PhaseCompleted)
		if f.hcu().Status.Phase == upgradev1alpha1.PhaseBlocked {
			t.Fatalf("0-replica pool with ReachedIgnitionEndpoint=False blocked: %s", f.hcu().Status.Message)
		}
	})

	t.Run("Replace scale-up with ReachedIgnitionEndpoint=False stays Progressing without <nil>", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "Replace", 1, 1)
		np := f.object("NodePool", "pool-0")
		_ = unstructured.SetNestedField(np.Object, int64(2), "spec", "replicas")
		conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
		conditions = append(conditions,
			map[string]interface{}{"type": "ReachedIgnitionEndpoint", "status": "False", "reason": "ignitionNotReached"},
			map[string]interface{}{"type": "UpdatingVersion", "status": "True"}, // omitted message must not render <nil>
		)
		_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
		f.publish(np)

		f.step() // "" -> Idle -> PreflightChecks
		f.step() // PreflightChecks waits on quiescence (must NOT enter Blocked!)
		got := f.hcu()
		if got.Status.Phase != upgradev1alpha1.PhasePreflightChecks {
			t.Fatalf("phase = %s, want PreflightChecks (msg=%s)", got.Status.Phase, got.Status.Message)
		}
		if strings.Contains(got.Status.Message, "<nil>") {
			t.Fatalf("omitted condition message rendered literal <nil>: %q", got.Status.Message)
		}
	})
}

// P1 #2: Stale preflight quiescence blockers clear when an earlier gate short-circuits after recovery.
func TestStalePreflightQuiescenceBlockerClearsWhenEarlierGateShortCircuits(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	f.r.LogScraper = &DefaultMockLogScraper{MockLogs: "2026-01-01T00:00:00Z\terror when evicting pods/stuck-pod from node worker-1"}

	// 1. Trigger non-quiescent pool wait in PreflightChecks
	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedField(np.Object, int64(2), "spec", "replicas")
	f.publish(np)

	f.step() // "" -> Idle -> PreflightChecks
	f.step() // PreflightChecks records pool-0 Blocked + DrainDiagnostics
	if f.hcu().Status.NodeBlockersSummary != "1/1 pools blocked" {
		t.Fatalf("setup NodeBlockersSummary = %q, want '1/1 pools blocked'", f.hcu().Status.NodeBlockersSummary)
	}

	// 2. Recover pool-0 back to 1 replica while making an earlier gate (Upgradeable=False) short-circuit!
	np = f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedField(np.Object, int64(1), "spec", "replicas")
	f.publish(np)

	hc := f.object("HostedCluster", "example")
	hcConds, _, _ := unstructured.NestedSlice(hc.Object, "status", "conditions")
	hcConds = append(hcConds, map[string]interface{}{
		"type": "ClusterVersionUpgradeable", "status": "False", "reason": "AdminAckRequired",
		"message": "Kubernetes 1.33 requires admin ack", "observedGeneration": hc.GetGeneration(),
	})
	_ = unstructured.SetNestedSlice(hc.Object, hcConds, "status", "conditions")
	f.publish(hc)

	f.step() // Short-circuits at canInitiateControlPlane BEFORE reconcileWorkerQuiescenceGate
	got := f.hcu()
	if got.Status.NodeBlockersSummary != "None" {
		t.Fatalf("stale quiescence blocker leaked into NodeBlockersSummary: %q (statuses=%+v, diag=%+v)", got.Status.NodeBlockersSummary, got.Status.NodePoolStatuses, got.Status.DrainDiagnostics)
	}
	if len(got.Status.NodePoolStatuses) > 0 && len(got.Status.NodePoolStatuses[0].Blockers) != 0 {
		t.Fatalf("stale pool Blockers were not cleared: %+v", got.Status.NodePoolStatuses[0])
	}
	for _, m := range collectedGauges(t, metricNodePoolBlocked) {
		if m.GetGauge().GetValue() != 0 {
			t.Fatalf("hypershift_upgrade_nodepool_blocked remained %v after pool recovered", m.GetGauge().GetValue())
		}
	}
}

// P1 #3: Quiescence recovery refreshes per-pool Nodes and zeroes stale Draining/DrainBlocked counts.
func TestQuiescenceRecoveryRefreshesPerPoolNodesAndClearsStaleDrainCounts(t *testing.T) {
	f := newUpgradeFlow(t, false, "Replace", 1, 1)
	future := metav1.NewTime(f.clock.Now().Add(time.Hour))
	hcu := f.hcu()
	hcu.Spec.ControlPlane.StartAt = &future
	f.publish(hcu)

	// Create a draining CAPI Machine while pool-0 is non-quiescent (2 -> 1 scale-down)
	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedField(np.Object, int64(2), "spec", "replicas")
	f.publish(np)

	nowStr := f.clock.Now().Format(time.RFC3339)
	drainingMachine := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "cluster.x-k8s.io/v1beta1",
		"kind":       "Machine",
		"metadata": map[string]interface{}{
			"name":              "pool-0-draining",
			"namespace":         "clusters-example",
			"deletionTimestamp": nowStr,
			"annotations":       map[string]interface{}{workerPoolAnnotation: "clusters/pool-0"},
		},
		"status": map[string]interface{}{
			"deletion": map[string]interface{}{"nodeDrainStartTime": nowStr},
			"conditions": []interface{}{
				map[string]interface{}{
					"type": "DrainingSucceeded", "status": "False", "reason": "DrainingFailed",
					"message": "Cannot evict pod default/app-0: pdb violation",
				},
			},
		},
	}}
	_ = f.c.Create(context.Background(), drainingMachine)

	f.step() // "" -> Idle -> PreflightChecks
	f.step() // PreflightChecks records Draining=1, DrainBlocked=1
	if f.hcu().Status.AggregatedNodeStatus.Draining != 1 || f.hcu().Status.AggregatedNodeStatus.DrainBlocked != 1 {
		t.Fatalf("setup AggregatedNodeStatus = %+v, want Draining=1 DrainBlocked=1", f.hcu().Status.AggregatedNodeStatus)
	}

	// Finish drain (delete Machine) and restore pool-0 to 1 ready replica -> advances to PendingSchedule
	_ = f.c.Delete(context.Background(), drainingMachine)
	np = f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedField(np.Object, int64(1), "spec", "replicas")
	f.publish(np)

	f.until(upgradev1alpha1.PhasePendingSchedule)
	got := f.hcu()
	if got.Status.AggregatedNodeStatus.Draining != 0 || got.Status.AggregatedNodeStatus.DrainBlocked != 0 || got.Status.AggregatedNodeStatus.Total != 1 {
		t.Fatalf("stale Draining/DrainBlocked survived into PendingSchedule: %+v", got.Status.AggregatedNodeStatus)
	}
	if len(got.Status.NodePoolStatuses) != 1 || got.Status.NodePoolStatuses[0].Nodes.Total != 1 || got.Status.NodePoolStatuses[0].Nodes.Draining != 0 || got.Status.NodePoolStatuses[0].Phase == "Blocked" {
		t.Fatalf("per-pool Nodes/Phase not refreshed on quiescence recovery: %+v", got.Status.NodePoolStatuses)
	}
}

// Reproduces Point 2 production trap: while HUC holds pausedUntil="true" (lockBaseline=5 -> gen=6),
// editing NodePool.spec (non-rollout metadata OR held scale-up 1 -> 2) advances generation to 7 (> baseline+1).
// HyperShift advances UpdatingVersion/UpdatingConfig/AllMachinesReady/AllNodesHealthy to gen=7, while
// Ready.observedGeneration stays frozen at 5 because HyperShift skips capi.Reconcile while paused.
// HUC must NOT deadlock its own locked pool in externalWork, and must unlock & enact held scale-up!
func TestHUCLockedPoolGenerationSkewDoesNotSelfDeadlockAndUnlocksHeldScaleUp(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)

	// Advance through preflight so HUC acquires worker lock on pool-0 (gen 1 -> 2, lockBaseline="1").
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	np := f.object("NodePool", "pool-0")
	if np.GetAnnotations()[workerLockOwner] == "" || np.GetAnnotations()[workerLockGeneration] != "1" {
		t.Fatalf("expected HUC lock with baseline=1, got annotations=%v", np.GetAnnotations())
	}

	// User scales pool-0 from 1 -> 2 replicas (and touches labels) while HUC holds pausedUntil="true":
	// generation becomes 4 (> 1 + 1)! HyperShift updates signalConditions to gen=4, while Ready stays at obsGen=1!
	np.SetGeneration(4)
	_ = unstructured.SetNestedField(np.Object, int64(2), "spec", "replicas")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": int64(1)},
		map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": int64(4)},
		map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": int64(4)},
		map[string]interface{}{"type": "AllMachinesReady", "status": "True", "observedGeneration": int64(4)},
		map[string]interface{}{"type": "AllNodesHealthy", "status": "True", "observedGeneration": int64(4)},
	}, "status", "conditions")
	f.publish(np)

	// Complete CP hop -> enter UpgradingNodePools -> pool-0 MUST unlock and actuate (NOT trap in Blocked externalWork!)
	f.publish(f.completeCP())
	f.step()
	f.until(upgradev1alpha1.PhaseUpgradingNodePools)
	f.step() // Actuate pool-0!

	got := f.hcu()
	if len(got.Status.NodePoolStatuses) != 1 || got.Status.NodePoolStatuses[0].Phase != "Upgrading" {
		t.Fatalf("locked pool with gen > baseline+1 deadlocked in %+v instead of unlocking into Upgrading", got.Status.NodePoolStatuses)
	}
	unlockedNP := f.object("NodePool", "pool-0")
	pause, _, _ := unstructured.NestedString(unlockedNP.Object, "spec", "pausedUntil")
	if pause != "" || unlockedNP.GetAnnotations()[workerLockOwner] != "" {
		t.Fatalf("expected HUC lock to be removed on actuation, got pause=%q annos=%v", pause, unlockedNP.GetAnnotations())
	}
}

func TestBaselinelessHUCLockSelfHealsAndStaleGenerationDiagnosticsAreExplicit(t *testing.T) {
	t.Run("explicit diagnostic when unobserved generation lags under HUC lock", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "InPlace", 1, 1)
		np := f.object("NodePool", "pool-0")
		np.SetGeneration(7)
		_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
		annos := np.GetAnnotations()
		annos[workerLockOwner] = string(f.hcu().UID)
		annos[workerLockOriginal] = "null"
		annos[workerLockGeneration] = "5"
		np.SetAnnotations(annos)
		// HyperShift has NOT observed gen 7 on UpdatingVersion yet (obsGen still 1).
		f.publish(np)

		f.step() // "" -> Idle -> PreflightChecks
		f.step() // PreflightChecks surfaces explicit lockBaseline / frozen Ready message!
		msg := f.hcu().Status.Message
		for _, needle := range []string{
			"Waiting for NodePool condition Ready=True on generation 7",
			"frozen at observedGeneration=1",
			`HUC lock spec.pausedUntil="true"`,
			`lockBaseline="5"`,
		} {
			if !strings.Contains(msg, needle) {
				t.Fatalf("Status.Message %q missing explicit lock-skew detail %q", msg, needle)
			}
		}
	})

	t.Run("baselineless HUC lock recovers once pre-pause conditions prove health", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "InPlace", 1, 1)
		np := f.object("NodePool", "pool-0")
		np.SetGeneration(3)
		_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
		annos := np.GetAnnotations()
		annos[workerLockOwner] = string(f.hcu().UID)
		annos[workerLockOriginal] = "null"
		delete(annos, workerLockGeneration) // missing baseline annotation from earlier non-quiescent lock
		np.SetAnnotations(annos)
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": int64(1)},
			map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "AllMachinesReady", "status": "True", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "AllNodesHealthy", "status": "True", "observedGeneration": int64(3)},
		}, "status", "conditions")
		f.publish(np)

		f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
	})

	t.Run("baselineless HUC lock recovers on 0-replica NodePool with AsExpected False conditions", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "Replace", 1, 1)
		hcu := f.hcu()
		hcu.Spec.TargetReleaseImage = regressionImage("4.20.0")
		f.publish(hcu)
		np := f.object("NodePool", "pool-0")
		np.SetGeneration(3)
		_ = unstructured.SetNestedField(np.Object, int64(0), "spec", "replicas")
		_ = unstructured.SetNestedField(np.Object, int64(0), "status", "replicas")
		unstructured.RemoveNestedField(np.Object, "status", "nodesInfo")
		_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
		annos := np.GetAnnotations()
		annos[workerLockOwner] = string(f.hcu().UID)
		annos[workerLockOriginal] = "null"
		delete(annos, workerLockGeneration)
		np.SetAnnotations(annos)
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": int64(1)},
			map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "AllMachinesReady", "status": "False", "reason": "AsExpected", "observedGeneration": int64(3)},
			map[string]interface{}{"type": "AllNodesHealthy", "status": "False", "reason": "AsExpected", "observedGeneration": int64(3)},
		}, "status", "conditions")
		f.publish(np)
		md := &unstructured.Unstructured{}
		md.SetGroupVersionKind(gvkMachineDeployment)
		f.get(md, "clusters-example", "pool-0")
		_ = unstructured.SetNestedField(md.Object, int64(0), "spec", "replicas")
		_ = unstructured.SetNestedField(md.Object, int64(0), "status", "replicas")
		_ = unstructured.SetNestedField(md.Object, int64(0), "status", "updatedReplicas")
		_ = unstructured.SetNestedField(md.Object, int64(0), "status", "readyReplicas")
		_ = unstructured.SetNestedField(md.Object, int64(0), "status", "availableReplicas")
		f.publish(md)

		f.until(upgradev1alpha1.PhaseUpgradingNodePools)
		f.step() // Run first reconcileNodePools pass to unlock pool-0
		// Once unlocked in UpgradingNodePools, HyperShift's capi.Reconcile runs and advances Ready.observedGeneration
		np = f.object("NodePool", "pool-0")
		if p, found, _ := unstructured.NestedString(np.Object, "spec", "pausedUntil"); found && p == "true" {
			t.Fatalf("expected HUC to unlock 0-replica baselineless-locked NodePool in UpgradingNodePools")
		}
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": np.GetGeneration()},
			map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": np.GetGeneration()},
			map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": np.GetGeneration()},
			map[string]interface{}{"type": "AllMachinesReady", "status": "False", "reason": "AsExpected", "observedGeneration": np.GetGeneration()},
			map[string]interface{}{"type": "AllNodesHealthy", "status": "False", "reason": "AsExpected", "observedGeneration": np.GetGeneration()},
		}, "status", "conditions")
		f.publish(np)
		f.until(upgradev1alpha1.PhaseCompleted)
	})

	t.Run("locked gen skew still waits when AllMachinesReady=False (draining/deleting machine)", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "Replace", 1, 1)
		f.step() // "" -> Idle -> PreflightChecks -> PendingSchedule -> UpgradingControlPlane (locks pool-0)
		np := f.object("NodePool", "pool-0")
		baseGen, _ := strconv.ParseInt(np.GetAnnotations()[workerLockGeneration], 10, 64)
		// Simulate spec edit under HUC lock (gen > baseline+1) while an old Machine is still Deleting
		np.SetGeneration(baseGen + 2)
		_ = unstructured.SetNestedSlice(np.Object, []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": baseGen},
			map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": baseGen + 2},
			map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": baseGen + 2},
			map[string]interface{}{"type": "AllMachinesReady", "status": "False", "reason": "Deleting", "message": "1 of 2 machines are not ready: Machine deleting", "observedGeneration": baseGen + 2},
			map[string]interface{}{"type": "AllNodesHealthy", "status": "True", "observedGeneration": baseGen + 2},
		}, "status", "conditions")
		f.publish(np)

		f.step() // UpgradingControlPlane must wait for quiescence, not patch CP release
		hc := f.object("HostedCluster", f.hcu().Name)
		cpImg, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
		if cpImg == f.hcu().Spec.TargetReleaseImage {
			t.Fatalf("UpgradingControlPlane mutated HostedCluster while locked NodePool had AllMachinesReady=False (Deleting)")
		}
	})

	t.Run("recreated HCU UID surfaces actionable worker-lock-owner annotation guidance", func(t *testing.T) {
		f := newUpgradeFlow(t, false, "InPlace", 1, 1)
		np := f.object("NodePool", "pool-0")
		_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
		annos := np.GetAnnotations()
		annos[workerLockOwner] = "old-deleted-hcu-uid"
		annos[workerLockOriginal] = "null"
		np.SetAnnotations(annos)
		f.publish(np)

		f.step() // "" -> Idle -> PreflightChecks
		f.step() // PreflightChecks -> Blocked with actionable annotation guidance
		got := f.hcu()
		if got.Status.Phase != upgradev1alpha1.PhaseBlocked {
			t.Fatalf("phase = %s, want Blocked on stale foreign lock", got.Status.Phase)
		}
		if !strings.Contains(got.Status.Message, `upgrade.huc.0xshift.dev/worker-lock-owner="old-deleted-hcu-uid"`) {
			t.Fatalf("Status.Message %q missing explicit worker-lock-owner annotation detail", got.Status.Message)
		}
	})
}

func TestUnpauseIntoBlockedGatePreservesPhaseBeforeBlock(t *testing.T) {
	f := newUpgradeFlow(t, false, "InPlace", 1, 1)
	// Block in PreflightChecks on terminal InfrastructureFailure (populates NodePoolStatuses before CP upgrade)
	np := f.object("NodePool", "pool-0")
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": "False", "reason": "WaitingForAvailableMachines", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "AllMachinesReady", "status": "False", "reason": "InfrastructureFailure", "message": "quota exceeded", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "AllNodesHealthy", "status": "True", "observedGeneration": np.GetGeneration()},
	}, "status", "conditions")
	f.publish(np)
	f.step() // "" -> Idle -> PreflightChecks
	f.step() // PreflightChecks -> Blocked (PhaseBeforeBlock = PreflightChecks)
	if got := f.hcu(); got.Status.Phase != upgradev1alpha1.PhaseBlocked || got.Status.PhaseBeforeBlock != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("setup got Phase=%s PhaseBeforeBlock=%s", got.Status.Phase, got.Status.PhaseBeforeBlock)
	}

	// Operator pauses while Blocked, then sets invalid pausedUntil (or triggers early gate) while unpausing
	paused := "true"
	hcu := f.hcu()
	hcu.Spec.PausedUntil = &paused
	f.publish(hcu)
	f.step() // Blocked -> Paused (PhaseBeforePause = Blocked, PhaseBeforeBlock = PreflightChecks)

	badPause := "not-an-rfc3339-timestamp"
	hcu = f.hcu()
	hcu.Spec.PausedUntil = &badPause
	f.publish(hcu)
	_, _ = f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(hcu)})

	got := f.hcu()
	if got.Status.Phase != upgradev1alpha1.PhaseBlocked {
		t.Fatalf("Phase = %s, want Blocked", got.Status.Phase)
	}
	if got.Status.PhaseBeforeBlock != upgradev1alpha1.PhasePreflightChecks {
		t.Fatalf("PhaseBeforeBlock = %s, want PreflightChecks (must not be clobbered with Blocked or skip CP upgrade)", got.Status.PhaseBeforeBlock)
	}

	// Clear pause and restore healthy NodePool -> must resume PreflightChecks and upgrade CP, NEVER jump straight to UpgradingNodePools
	hcu.Spec.PausedUntil = nil
	f.publish(hcu)
	_ = unstructured.SetNestedSlice(np.Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": "True", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "UpdatingVersion", "status": "False", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "UpdatingConfig", "status": "False", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "AllMachinesReady", "status": "True", "observedGeneration": np.GetGeneration()},
		map[string]interface{}{"type": "AllNodesHealthy", "status": "True", "observedGeneration": np.GetGeneration()},
	}, "status", "conditions")
	f.publish(np)
	f.until(upgradev1alpha1.PhaseVerifyingControlPlane)
}

func TestLockedRecoveryRequiresBothFreshHealthConditions(t *testing.T) {
	for _, missing := range []string{"AllMachinesReady", "AllNodesHealthy"} {
		for _, defect := range []string{"missing", "stale", "unknown"} {
			t.Run(missing+"/"+defect, func(t *testing.T) {
				hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
				hcu.UID = "upgrade"
				np := regressionNP("workers", "")
				np.SetGeneration(5)
				backing := readyWorkerFixture(np, regressionImage("4.20.0"))
				np.SetGeneration(7)
				ann := np.GetAnnotations()
				ann[workerLockOwner], ann[workerLockOriginal] = string(hcu.UID), "null"
				ann[workerLockGeneration], ann[workerLockConfig] = "5", ann[workerCurrentConfig]
				np.SetAnnotations(ann)
				_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
				setObservedCondition(np, "UpdatingVersion", "False", 7)
				setObservedCondition(np, "UpdatingConfig", "False", 7)
				conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
				for _, typ := range []string{"AllMachinesReady", "AllNodesHealthy"} {
					if typ == missing && defect == "missing" {
						continue
					}
					c := map[string]interface{}{"type": typ, "status": "True", "observedGeneration": int64(7)}
					if typ == missing && defect == "stale" {
						c["observedGeneration"] = int64(5)
					}
					if typ == missing && defect == "unknown" {
						c["status"] = "Unknown"
					}
					conditions = append(conditions, c)
				}
				_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
				r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: []client.Object{np, backing}}}
				a, err := r.assessWorkerQuiescence(context.Background(), hcu, np)
				if err != nil || a.complete {
					t.Fatalf("unsafe health accepted: %+v, %v", a, err)
				}
			})
		}
	}
}

func TestZeroPopulationLockRecoveryRequiresAuthoritativeProof(t *testing.T) {
	for _, strategy := range []string{"Replace", "InPlace"} {
		for _, mode := range []string{"autoscaled", "held scaleup", "baselineless"} {
			for _, defect := range []string{"none", "stale CAPI", "bootstrap drift", "population", "ownership", "delegated hash"} {
				t.Run(strategy+"/"+mode+"/"+defect, func(t *testing.T) {
					hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
					hcu.UID = "upgrade"
					np := regressionNP("workers", "")
					np.SetGeneration(5)
					backing := readyWorkerFixture(np, regressionImage("4.20.0"))
					np.SetGeneration(7)
					_ = unstructured.SetNestedField(np.Object, strategy, "spec", "management", "upgradeType")
					if strategy == "InPlace" {
						backing.SetGroupVersionKind(gvkMachineSet)
						ann := backing.GetAnnotations()
						ann[workerCurrentConfig], ann[workerTargetConfig] = "config-hash", "config-hash"
						backing.SetAnnotations(ann)
					}
					unstructured.RemoveNestedField(np.Object, "spec", "replicas")
					unstructured.RemoveNestedField(np.Object, "status", "nodesInfo")
					_ = unstructured.SetNestedField(np.Object, int64(0), "status", "replicas")
					if mode == "held scaleup" {
						_ = unstructured.SetNestedField(np.Object, int64(3), "spec", "replicas")
					}
					_ = unstructured.SetNestedField(backing.Object, int64(0), "spec", "replicas")
					for _, field := range []string{"replicas", "updatedReplicas", "readyReplicas", "availableReplicas"} {
						unstructured.RemoveNestedField(backing.Object, "status", field)
					}
					ann := np.GetAnnotations()
					ann[workerLockOwner], ann[workerLockOriginal] = string(hcu.UID), "null"
					ann[workerLockGeneration], ann[workerLockConfig] = "5", ann[workerCurrentConfig]
					if mode == "baselineless" {
						delete(ann, workerLockGeneration)
					}
					np.SetAnnotations(ann)
					_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
					setObservedCondition(np, "UpdatingVersion", "False", 7)
					setObservedCondition(np, "UpdatingConfig", "False", 7)
					conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
					for _, typ := range []string{"AllMachinesReady", "AllNodesHealthy"} {
						conditions = append(conditions, map[string]interface{}{"type": typ, "status": "False", "reason": "NotFound", "observedGeneration": int64(7)})
					}
					_ = unstructured.SetNestedSlice(np.Object, conditions, "status", "conditions")
					switch defect {
					case "stale CAPI":
						backing.SetGeneration(2)
					case "bootstrap drift":
						_ = unstructured.SetNestedField(backing.Object, "user-data-workers-other", "spec", "template", "spec", "bootstrap", "dataSecretName")
					case "population":
						_ = unstructured.SetNestedField(backing.Object, int64(1), "status", "replicas")
					case "ownership":
						ann := backing.GetAnnotations()
						ann[workerPoolAnnotation] = "other/pool"
						backing.SetAnnotations(ann)
					case "delegated hash":
						ann := np.GetAnnotations()
						ann[workerInProgressRolloutConfig] = "new-rollout"
						np.SetAnnotations(ann)
						ann = backing.GetAnnotations()
						ann[workerTargetRolloutConfig] = "new-rollout"
						backing.SetAnnotations(ann)
					}
					r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: []client.Object{np, backing}}}
					a, err := r.assessWorkerQuiescence(context.Background(), hcu, np)
					if err != nil || a.complete != (defect == "none") {
						t.Fatalf("unexpected zero proof: %+v, %v", a, err)
					}
				})
			}
		}
	}
}

func TestQuiescenceGatePreservesNilStartOwnershipAcrossRepeatedReplans(t *testing.T) {
	for _, defect := range []string{"rollout", "pause", "platform", "quiescent"} {
		t.Run(defect, func(t *testing.T) {
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			np := regressionNP("workers", "")
			backing := readyWorkerFixture(np, regressionImage("4.20.0"))
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{
				Name: np.GetName(), Phase: "Upgrading", TargetReleaseImage: regressionImage("4.20.1"),
				ConfigRollout: true, BaselineRolloutConfig: "original", BaselineMirrorHash: "mirror",
			}}
			switch defect {
			case "rollout":
				backing.SetGeneration(2)
			case "pause":
				_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
			case "platform":
				_ = unstructured.SetNestedField(np.Object, "None", "spec", "platform", "type")
			}
			r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: []client.Object{np, backing}}}
			for i := range 3 {
				if _, _, _, err := r.reconcileWorkerQuiescenceGate(context.Background(), hcu); err != nil {
					t.Fatal(err)
				}
				st := hcu.Status.NodePoolStatuses[0]
				if st.Phase != "Upgrading" || st.StartTime != nil || st.TargetReleaseImage != regressionImage("4.20.1") || !st.ConfigRollout || st.BaselineRolloutConfig != "original" || st.BaselineMirrorHash != "mirror" {
					t.Fatalf("lost durable ownership on pass %d: %+v", i, st)
				}
			}
		})
	}
}

func TestQuiescenceGateRecomputesCompletedAgainstCurrentPlan(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		for _, completed := range []bool{false, true} {
			hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
			np := regressionNP("workers", "")
			image := regressionImage("4.20.0")
			if completed {
				image = hcu.Spec.TargetReleaseImage
			}
			backing := readyWorkerFixture(np, image)
			hcu.Status.NodePoolStatuses = []upgradev1alpha1.NodePoolUpgradeStatus{{Name: np.GetName(), Phase: "Completed", TargetReleaseImage: regressionImage("4.20.0")}}
			objects := []client.Object{np, backing}
			if mixed {
				other := regressionNP("other", "")
				md := readyWorkerFixture(other, image)
				md.SetGeneration(2)
				objects = append(objects, other, md)
			}
			r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: objects}}
			if _, _, _, err := r.reconcileWorkerQuiescenceGate(context.Background(), hcu); err != nil {
				t.Fatal(err)
			}
			for _, st := range hcu.Status.NodePoolStatuses {
				if st.Name == np.GetName() && ((st.Phase == "Completed") != completed || st.TargetReleaseImage != hcu.Spec.TargetReleaseImage) {
					t.Fatalf("mixed=%v completed=%v: %+v", mixed, completed, st)
				}
			}
		}
	}
}

func TestQuiescenceGateSummaryPrefersTerminalFailure(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	waiting, failed := regressionNP("a-waiting", ""), regressionNP("z-failed", "")
	waitBacking := readyWorkerFixture(waiting, regressionImage("4.20.0"))
	failBacking := readyWorkerFixture(failed, regressionImage("4.20.0"))
	waitBacking.SetGeneration(2)
	conditions, _, _ := unstructured.NestedSlice(failed.Object, "status", "conditions")
	conditions = append(conditions, map[string]interface{}{"type": "ValidMachineConfig", "status": "False", "message": "terminal configuration error"})
	_ = unstructured.SetNestedSlice(failed.Object, conditions, "status", "conditions")
	r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: []client.Object{waiting, waitBacking, failed, failBacking}}}
	ok, blocked, summary, err := r.reconcileWorkerQuiescenceGate(context.Background(), hcu)
	if err != nil || ok || !blocked || !strings.Contains(summary, "terminal configuration error") || !strings.Contains(summary, "+1 other") {
		t.Fatalf("terminal failure hidden: %v %v %q %v", ok, blocked, summary, err)
	}
}

func TestQuiescenceGateLeavesUntouchedNoOpStatusesEmpty(t *testing.T) {
	hcu := regressionHCU(upgradev1alpha1.PhasePreflightChecks)
	np := regressionNP("workers", "")
	backing := readyWorkerFixture(np, hcu.Spec.TargetReleaseImage)
	r := &HostedClusterUpgradeReconciler{Client: &regressionClient{objects: []client.Object{np, backing}}}
	ok, blocked, _, err := r.reconcileWorkerQuiescenceGate(context.Background(), hcu)
	if err != nil || !ok || blocked || len(hcu.Status.NodePoolStatuses) != 0 {
		t.Fatalf("no-op preflight enrolled workers: %+v, %v", hcu.Status, err)
	}
}
