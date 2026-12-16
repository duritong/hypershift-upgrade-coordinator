# Worker NodePool Assessment

HUC orchestrates worker upgrades by managing NodePool specifications and observing the underlying Cluster API (CAPI) machine resources. This document explains how HUC assesses worker readiness and verifies rollout completion.

---

## 1. Rollout Strategies: Replace vs. InPlace

HyperShift supports two distinct upgrade strategies for NodePools:

### A. Replace Strategy (`MachineDeployment`)
- **Mechanism:** Worker nodes are upgraded by rolling out new machine instances. A new CAPI `MachineSet` is created, and nodes are replaced progressively according to rollout settings.
- **Completion Criteria:** A Replace rollout is verified when:
  - The CAPI `MachineDeployment` reports `observedGeneration == generation`.
  - Replicas, updated replicas, and available replicas all match the desired count (`replicas == updatedReplicas == availableReplicas`).
  - Upstream HyperShift `MachineDeploymentComplete` child `MachineSet` revision parity: child `MachineSet`s at older revisions report `replicas == 0`, and the child `MachineSet` matching `deployment.cluster.x-k8s.io/revision` reports `replicas == availableReplicas == desired`. (CAPI v1.14+ `status.v1beta2.upToDateReplicas` is intentionally not consulted because CAPI compares raw kubelet versions against OCP release versions).
  - The `NodePool` reports `Ready=True`, `UpdatingVersion=False`, and `UpdatingConfig=False`.
  - The active release image matches the target release, any active `hypershift.openshift.io/nodePoolInProgressRolloutConfig` is cleared (and `nodePoolCurrentRolloutConfig` is initialized when `nodePoolTargetRolloutConfig` is present on HyperShift 4.24+), and (for IDMS mirror rollouts that record `baselineRolloutConfig`) the recorded rollout/config hash (`nodePoolCurrentRolloutConfig` or `cfg:<nodePoolCurrentConfig>` on HyperShift 4.20–4.23) has advanced past `baselineRolloutConfig`.

### B. InPlace Strategy (`MachineSet`)
- **Mechanism:** Operating system and container runtime updates are applied in place to existing machines without recreating physical/virtual instances.
- **Completion Criteria:** A MachineSet in-place rollout is verified when:
  - The underlying CAPI `MachineSet` reports matching current and target configuration hashes (`targetConfigVersionHash == currentConfigVersionHash`).
  - All worker nodes have completed Machine Config Daemon (MCD) reconciliation.
  - The `NodePool` reports `Ready=True`, `UpdatingVersion=False`, and `UpdatingConfig=False`.
  - Active replicas match desired capacity and report healthy status.
  - Failure surfacing: if any node degrades during MCD reconciliation, HCCO sets `hypershift.openshift.io/nodePoolUpgradeInProgressFalse` and HyperShift sets `UpdatingConfig=False` with `Reason: InplaceUpgradeFailed`; HUC extracts the degraded node and MCD failure message directly into `status.nodePoolStatuses[].blockers`.
  - Progress telemetry: during active in-place rollouts, HUC parses `Upgraded: <N>` from `hypershift.openshift.io/nodePoolUpgradeInProgressTrue` so `Nodes.Updated` and rollout gauges advance per node rather than jumping 0 to 100%.

Configuration-only rollouts use plan-aware completion and progress rather than version counts. Per-NodePool `config`/`tuningConfig` rollouts verify current-generation `NodePool` conditions (including `ValidTuningConfig=True` when `tuningConfig` is non-empty and `performance.operator.openshift.io/Available=True` when a `PerformanceProfile` is configured), cleared `nodePoolInProgressRolloutConfig`, and CAPI parity—so sysctl-only `Tuned` updates complete without changing the rendered config hash. By contrast, `controlPlane.imageContentSources` mirror rollouts additionally persist each pool's pre-change version-independent config hash (`nodePoolCurrentRolloutConfig` on HyperShift 4.24+, or `cfg:<nodePoolCurrentConfig>` on HyperShift 4.20–4.23) in `baselineRolloutConfig` before actuation and require that same-domain hash to advance before declaring completion. Because both baseline hashes exclude the release version, they must not be equated with the backing resource's versioned target hash. Pending pools report zero updated nodes until new-target evidence is observed (via `nodePoolInProgressRolloutConfig` on HyperShift 4.24+, or a new CAPI bootstrap `user-data-<np>-<hash>` / `nodePoolTargetConfigVersion` on HyperShift 4.20–4.23). Replace progress uses the current revision's available `MachineSet` replicas; InPlace progress is tied to the actual target configuration.

---

## 2. Worker Quiescence Before Control Plane Changes

To ensure platform stability, HUC verifies that worker nodes are **quiescent** before initiating any control plane release change:

- **Definition of Quiescence:** A NodePool is quiescent when it is paused (`pausedUntil: "true"`) and is not currently executing in-flight version or configuration rollouts.
- **Enforcement:** Before updating `HostedCluster.spec.release.image` (for both intermediate and target hops), HUC verifies that all associated NodePools are quiescent.
- **Lock Acquisition:** HUC acquires coordinator-owned worker locks on all NodePools, recording the original user pause state so it can be restored upon rollout completion.
- **Held Spec Edits:** A later NodePool generation under an owned pause lock requires current `AllMachinesReady` and `AllNodesHealthy` evidence; missing, stale, or unknown health conditions are not readiness. A held scale change can be assessed against the deployed CAPI population only with matching ownership and bootstrap evidence. Empty autoscaled pools and held zero-to-positive scale-ups additionally require authoritative zero-population proof; `NotFound` alone never proves quiescence.

---

## 3. Worker Lock Lifecycle

- **Ownership Tracking:** HUC tracks its worker locks using the `upgrade.huc.0xshift.dev/worker-lock-owner` annotation containing the upgrade CR's UID.
- **Preserving User Pauses:** If a NodePool was already paused by an SRE prior to the upgrade, HUC records the original pause state in `upgrade.huc.0xshift.dev/worker-lock-original-pause`. When the upgrade finishes, HUC restores the original user pause rather than forcing the pool to unpause.
- **Finalizer Restoration:** HUC registers a finalizer on the `HostedClusterUpgrade` CR. If the upgrade CR is deleted while worker locks are active, HUC cleanly restores the original pause states on all NodePools before completing deletion.

---

## 4. Sequential Group Orchestration

- **Priority Ordering:** NodePools are organized into logical rollout groups using the label `upgrade.huc.0xshift.dev/group`.
- **Group Sequence:** Groups roll out in the sequence specified in `spec.nodePoolGroups[]`. The `"default"` group is automatically appended to the end for any unlabeled pools.
- **Concurrency Control:** Within an active group, HUC upgrades NodePools in parallel up to the limit set by `spec.rolloutPolicy.maxParallelNodePools` (defaulting to 1). Subsequent groups wait until the active group completes verification.

---

## 5. Read-Only Node Drain & Force-Drain Timeout Telemetry

HUC observes worker node drains read-only without mutating `NodePool.spec.nodeDrainTimeout` or deleting guest pods:

- **`Replace` Strategy (CAPI `Machine` Drains):** When HyperShift retires old `Machine` instances, HUC reads `Machine` deletion conditions (`PreDrainDeleteHookSucceeded`, `DrainingSucceeded`, `VolumeDetachSucceeded`), `status.deletion.nodeDrainStartTime` / `waitForNodeVolumeDetachStartTime`, and `spec.nodeDrainTimeout` / `spec.nodeVolumeDetachTimeout`. Active drains are reported per pool in `status.nodePoolStatuses[].drains` and counted in `nodes.draining` / `nodes.drainBlocked`. When a positive timeout is configured on the `NodePool`, HUC computes `forceDrainAt` and exports remaining seconds via `hypershift_upgrade_nodepool_force_drain_remaining_seconds`.
- **`InPlace` Strategy (HCCO Drainer Logs):** Because `InPlace` upgrades do not delete CAPI `Machine`s (and upstream HyperShift's HCCO drainer retries indefinitely without reading `nodeDrainTimeout`), HUC complements CAPI inspection with bounded HCCO drain log collection (`status.drainDiagnostics`), surfacing unresolved eviction failures in `status.nodeBlockersSummary` (`NODE-BLOCKERS` column in `oc get hostedclusterupgrade`).
