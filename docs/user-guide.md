# HyperShift Upgrade Coordinator User Guide

This user guide explains how to install, configure, and operate the **HyperShift Upgrade Coordinator (HUC)** to automate and observe upgrades for OpenShift Hosted Control Planes and worker NodePools.

---

## 1. Overview

The HyperShift Upgrade Coordinator is a Kubernetes operator that automates multi-stage upgrades of OpenShift Hosted Control Planes and worker NodePools.

### Key Capabilities
- **Coaligned Naming:** Binds each `HostedClusterUpgrade` directly to its matching `HostedCluster` by name and namespace.
- **EUS Multi-Hop Upgrades:** Orchestrates 2-minor version hops (e.g. 4.14 → 4.15 → 4.16) in a single declarative resource, holding worker nodes paused until the control plane reaches the target release.
- **Scheduled Rollouts:** Configures independent earliest-start gates (`startAt`) for control plane and worker groups.
- **Group Rollout Sequencing:** Upgrades worker NodePools sequentially by group (`upgrade.huc.0xshift.dev/group`), allowing critical infrastructure pools to verify before general compute nodes upgrade.
- **NodePool Concurrency Bounds:** Limits concurrent NodePool upgrades within an active group (`maxParallelNodePools`).
- **Comprehensive Guest Cluster Observation:** Validates guest `ClusterVersion`, in-tree `ClusterOperators`, and OpenShift Virtualization health at every upgrade step using scoped, short-lived tokens.
- **Automated Drain Diagnostics:** Gathers HCCO logs to surface cluster-level drain and pod eviction blockers during rolling worker updates.

---

## 2. Prerequisites

Before installing the coordinator:
1. An active Kubernetes or OpenShift cluster running the HyperShift operator.
2. CLI access via `oc` or `kubectl` with cluster-admin privileges.
3. The `kustomize` CLI binary (v5 or later).
4. One or more managed `HostedCluster` resources (e.g. in the `clusters` namespace).

---

## 3. Installation & Guest Access Setup

By default, the coordinator runs in the `hypershift-upgrade-coordinator` namespace.

### Step 1: Create the Operator Namespace
```bash
oc create namespace hypershift-upgrade-coordinator
```

### Step 2: Deploy HUC via Kustomize
Deploy all CRDs, RBAC, admission webhooks, Prometheus rules, and the coordinator deployment:
```bash
kustomize build config/default | oc apply -f -
```

### Step 3: Verify the Deployment
Confirm that the coordinator pod is running:
```bash
oc get pods -n hypershift-upgrade-coordinator
```

---

## 4. Configuration Flags & Guest Connectivity

The coordinator supports the following deployment flags:

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--operator-namespace` | Derived from Pod namespace | Namespace where HUC is deployed and stores observer delivery secrets. |
| `--hosted-cluster-namespace` | `clusters` | Filters which namespaces HUC reconciles. Leave empty (`""`) to manage all namespaces across the fleet. |
| `--guest-endpoint-mode` | `internal` | How HUC connects to the guest kube-apiserver: `internal` (uses cluster-internal Service DNS) or `published` (uses external kubeconfig address). |
| `--guest-observer-namespace` | `huc-guest-observer` | Dedicated namespace created inside each hosted guest cluster for observer resources. |

### Network Connectivity Requirements
- **Management Plane:** HUC must have network egress to management cluster APIs and the HCP namespaces (`clusters-<name>`).
- **Guest Cluster Access:**
  - In `internal` mode (default), HUC connects directly to `kube-apiserver.<derived-control-plane-namespace>.svc` on its Service port with private TLS verification. Ensure network policies allow egress from HUC to the control plane namespaces.
  - In `published` mode, ensure the external/published API server endpoint is reachable from the coordinator pod.

### Scoped Observer Credentials
HUC uses least-privilege credentials to inspect the guest cluster:
- **Bootstrap:** Uses the administrative kubeconfig from `HostedCluster.status.kubeconfig` once to establish observer RBAC.
- **Observer Role:** Creates a dedicated ServiceAccount and ClusterRole (`observer-v2`) in the guest cluster with strictly read-only permissions (`get` on ClusterVersion; `list` on ClusterOperators, HyperConverged, and KubeVirt).
- **Short-Lived Tokens:** Issues 1-hour bearer tokens via `TokenRequest` and stores them in a Secret (`guest-observer-<HC_UID>`) inside HUC's deployment namespace.
- **Automatic Renewal:** Automatically rotates tokens before expiration.

---

## 5. Configuring NodePool Groups

Before initiating an upgrade, assign NodePools to logical rollout groups using labels:

```bash
# Infrastructure pools upgrade first:
oc label nodepool infra-pool -n clusters upgrade.huc.0xshift.dev/group=infra

# Compute pools upgrade afterward:
oc label nodepool workers-zone-a -n clusters upgrade.huc.0xshift.dev/group=compute
oc label nodepool workers-zone-b -n clusters upgrade.huc.0xshift.dev/group=compute
```

*Note: Any pool lacking an `upgrade.huc.0xshift.dev/group` label defaults to group `"default"`. Unlabeled pools are automatically upgraded in the final group.*

---

## 6. Triggering an Upgrade

To initiate an upgrade, apply a `HostedClusterUpgrade` manifest matching the target `HostedCluster` name and namespace:

```yaml
apiVersion: upgrade.0xshift.dev/v1alpha1
kind: HostedClusterUpgrade
metadata:
  name: production-cluster-01       # Must match target HostedCluster name exactly
  namespace: clusters               # Must match target HostedCluster namespace
spec:
  # Final target release (digest-pinned)
  targetReleaseImage: quay.io/openshift-release-dev/ocp-release:4.14.0-x86_64@sha256:e2c70fca183e380c6121a1c847806f11e839482123277235a8579db472b9ccf2

  # Optional intermediate release for 2-minor EUS hops
  intermediateReleaseImage: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711

  # Earliest start for the control plane
  controlPlane:
    startAt: "2026-08-15T02:00:00Z"

  # Maximum concurrent NodePool upgrades within an active group
  rolloutPolicy:
    maxParallelNodePools: 1

  # Ordered sequence of rollout groups with optional group-level config references
  nodePoolGroups:
    - name: infra
      startAt: "2026-08-15T04:00:00Z"
      config:
        - name: corp-kubelet
    - name: compute
      startAt: "2026-08-15T05:00:00Z"
      config:
        - name: corp-kubelet

  # Optional per-NodePool overrides for pools requiring specialized configurations
  nodePoolConfigs:
    - name: workers-compute-highmem
      config:
        - name: compute-highmem
```

Before applying this example, create the referenced source ConfigMaps in the HostedCluster namespace (standard mutable ConfigMaps managed in place by GitOps or immutable ConfigMaps are both supported; HUC automatically snapshots their payloads into cluster-isolated `immutable: true` ConfigMaps named `<base>-huc-<10hex>` on live NodePools and deletes superseded snapshots upon completion). Replace `workers-compute-highmem` with an existing NodePool belonging to that HostedCluster. Each `config` or `tuningConfig` list supports at most 10 distinct references.

### Configuration & IDMS Rollouts (Same OCP Version)

Updating `NodePool.spec.config`/`spec.tuningConfig` across multiple pools directly—or updating `HostedCluster.spec.imageContentSources` directly—causes HyperShift to drain nodes in every `NodePool` simultaneously. On topology-split clusters (such as a 3-node cluster with 3 single-node AZ `NodePool`s), concurrent drains leave zero schedulable capacity for PodDisruptionBudgets and core workloads, deadlocking the rollout. Routing these changes through `HostedClusterUpgrade` (with ArgoCD `ignoreDifferences` configured per the [GitOps Integration Guide](gitops.md)) serializes them under `nodePoolGroups` and `rolloutPolicy.maxParallelNodePools` (default `1`) so only one pool rolls out at a time:

1. Set `targetReleaseImage` to the cluster's current running digest-pinned release image (`samePayload`).
2. Configure desired `controlPlane.imageContentSources`, `nodePoolGroups[].config`/`tuningConfig`, or `nodePoolConfigs[]` referencing plain source ConfigMaps in `<hc_namespace>`—or, once initial snapshot adoption has reached `Completed` (so live `NodePool`s reference HUC's `<base>-huc-<10hex>` immutable snapshots rather than mutable source ConfigMaps), update the contents of an already-referenced mutable source ConfigMap in place.
3. Apply the update: HUC observes source ConfigMap metadata, detects the plan or payload digest change via `status.completedPlanHash`, materializes `<base>-huc-<10hex>` immutable snapshot ConfigMaps (tracked write-ahead in `status.managedConfigMaps`), locks worker pools before any cluster-wide mirror mutation, rolls out pools sequentially without any OpenShift version jump, and garbage-collects superseded snapshots once all pools converge.

For image mirror changes (`controlPlane.imageContentSources`), HUC verifies the contents (or deletion when clearing) of CPO's `ignition-config-40-image-content-source` ConfigMap before releasing workers. Each pool must then advance its recorded rollout hash; readiness at the unchanged OpenShift version is insufficient, and missing rollout baseline annotations block image mirror changes rather than allowing an unverified rollout. Existing `Completed` resources without a plan hash are reverified before recording one.

Apply the manifest:
```bash
oc apply -f upgrade.yaml
```

To schedule a subsequent upgrade in the future, simply update `targetReleaseImage` (and `intermediateReleaseImage`) in the existing manifest. Deleting and recreating the CR is not required.

---

## 7. State Machine, Status Messages & Recovery Paths

### A. Top-Level `status.phase` State Machine

Every `HostedClusterUpgrade` progresses along the green path (`Idle` $\to$ `Completed`). Two interrupt states (`Paused` and `Blocked`) preserve the exact interrupted step in `status.phaseBeforePause` and `status.phaseBeforeBlock`, resuming that step directly without restarting already-running or completed rollouts:

```mermaid
stateDiagram-v2
    [*] --> Idle: Create CR / Day-2 targetReleaseImage bump

    Idle --> PreflightChecks: Initialize
    PreflightChecks --> Installing: No Completed history yet
    Installing --> PreflightChecks: Initial install Completed

    PreflightChecks --> VerifyingControlPlane: Adopt in-flight target CP rollout
    PreflightChecks --> UpgradingNodePools: Adopt verified target CP (Day-1 bootstrap)
    PreflightChecks --> PendingSchedule: Baseline healthy + skew OK + NodePools locked

    PendingSchedule --> PendingSchedule: Before controlPlane.startAt
    PendingSchedule --> UpgradingControlPlane: Schedule open (or omitted)

    UpgradingControlPlane --> VerifyingControlPlane: Patch HC spec.release.image (Intermediate or Target)
    VerifyingControlPlane --> VerifyingControlPlane: CPCs rolling / CVO converging / transient restarts
    VerifyingControlPlane --> UpgradingControlPlane: Intermediate hop verified -> start Target hop
    VerifyingControlPlane --> UpgradingNodePools: Target CP + Guest operators verified

    UpgradingNodePools --> UpgradingNodePools: Sequential group rollouts & drain monitoring
    UpgradingNodePools --> Completed: All NodePools + final CP & Guest gates verified
    Completed --> Idle: spec.targetReleaseImage updated in Git

    state "Paused (ArgoCD: Suspended)" as Paused
    state "Blocked (ArgoCD: Degraded)" as Blocked

    PreflightChecks --> Paused: spec.pausedUntil active
    PendingSchedule --> Paused: spec.pausedUntil active
    UpgradingControlPlane --> Paused: spec.pausedUntil active
    VerifyingControlPlane --> Paused: spec.pausedUntil active
    UpgradingNodePools --> Paused: spec.pausedUntil active
    Paused --> retry_pause: pausedUntil cleared or expired
    state retry_pause <<choice>>
    retry_pause --> PreflightChecks: via phaseBeforePause
    retry_pause --> PendingSchedule: via phaseBeforePause
    retry_pause --> UpgradingControlPlane: via phaseBeforePause
    retry_pause --> VerifyingControlPlane: via phaseBeforePause
    retry_pause --> UpgradingNodePools: via phaseBeforePause

    PreflightChecks --> Blocked: Safety / skew / payload / health gate failed
    UpgradingControlPlane --> Blocked: Pre-step health / skew / conflicting payload
    VerifyingControlPlane --> Blocked: Hard config/payload rejection or HC paused
    UpgradingNodePools --> Blocked: Unknown group label or unrecoverable API error
    Blocked --> retry_block: Every 30s or watch event (retryBlockedStep)
    state retry_block <<choice>>
    retry_block --> PreflightChecks: via phaseBeforeBlock
    retry_block --> UpgradingControlPlane: via phaseBeforeBlock
    retry_block --> VerifyingControlPlane: via phaseBeforeBlock
    retry_block --> UpgradingNodePools: via phaseBeforeBlock
```

### B. Sub-Step Verification & Worker Group Pipeline

Inside `VerifyingControlPlane` and `UpgradingNodePools`, HUC evaluates layered management and guest gates before advancing:

```mermaid
flowchart TD
    subgraph CP["VerifyingControlPlane (ArgoCD: Progressing)"]
        CP1{"Hard HC rejection? (ValidRelease*=False, ReconciliationActive=False)"}
        CP2{"All CPCs ready at expected version? (Upgraded == Total)"}
        CP3{"HC version & controlPlaneVersion Completed + Available=True & Degraded=False?"}
        CP4{"Scoped Guest Gate Ready? (ClusterVersion + all COs + OpenShift Virt)"}
        CP_NEXT["Next CP hop or UpgradingNodePools"]
        CP_BLK["Phase: Blocked (ArgoCD: Degraded)"]

        CP1 -- "Yes" --> CP_BLK
        CP1 -- "No (transient restarts tolerated)" --> CP2
        CP2 -- "No (N/M ready)" --> CP2
        CP2 -- "Yes (M/M ready)" --> CP3
        CP3 -- "No (CVO / pods settling)" --> CP3
        CP3 -- "Yes" --> CP4
        CP4 -- "Converging / Unhealthy" --> CP4
        CP4 -- "Ready" --> CP_NEXT
    end

    subgraph NP["UpgradingNodePools — Per-NodePool Status Lifecycle"]
        NP_WAIT_GRP["WaitingForGroup (Earlier group running)"]
        NP_SCHED["Scheduled (Before group startAt)"]
        NP_CONC["WaitingForConcurrency (maxParallelNodePools full)"]
        NP_BLK["Pool Blocked (User pause / external rollout / CP or Guest gate)"]
        NP_UPG["Upgrading (Unpaused + target image; CAPI/MCO + HCCO drain watch)"]
        NP_DONE["Pool Completed (Target version + fresh CAPI/InPlace proof)"]

        NP_WAIT_GRP --> NP_SCHED --> NP_CONC --> NP_UPG --> NP_DONE
        NP_CONC -. "Gate or user pause" .-> NP_BLK
        NP_BLK -. "Condition cleared" .-> NP_CONC
    end
```

### C. Status Message & Green-Path Runbook

| `status.phase` (Argo CD) | Typical `status.message` / Sub-State | What It Means | Expected / Required Action for Green Path |
| :--- | :--- | :--- | :--- |
| `Installing` (`Progressing`) | `HostedCluster is currently in initial installation...` | `HostedCluster.status.version.history` has no `Completed` entry yet. | **No action (wait).** Advances automatically to `PreflightChecks` once initial cluster install finishes. |
| `PreflightChecks` (`Progressing`) | `Preflight CP prerequisite: ...` or `guest SourceBaseline: Converging ...` or `requires ClusterVersionUpgradeable=True` | Cluster is healthy enough to avoid a hard block, but CVO/operators are still settling or `Upgradeable=False` is set. | **Wait** if operators are converging. If `ClusterVersionUpgradeable=False` persists, inspect guest `ClusterVersion` admin-acks / operator upgradeability blockers. |
| `PreflightChecks` / `UpgradingControlPlane` (`Progressing`) | `Waiting for worker NodePool quiescence: NodePool "<name>" (X/Y ready): ...` | A `NodePool` has an unfinished rollout or stuck node scale-up/provisioning (`AllMachinesReady=False`, `AllNodesHealthy=False`, or CAPI replica/generation lag) before a control-plane change. `NODE-BLOCKERS` summarizes affected pools; `STATUS-MESSAGE` and `status.nodePoolStatuses[].blockers` contain Machine and replica details. | **Wait** if nodes are actively provisioning/joining; if stuck (`WaitingForNodeRef` / `WaitingForInfrastructure`), inspect CAPI `Machine` / infra provider capacity (VMI/CSR/quota). Advances automatically once all desired nodes are `Ready`. |
| `PendingSchedule` (`Progressing`) | `Control Plane upgrade is scheduled to start at <RFC3339> (in ...)` | All preflight gates passed and worker NodePools are locked; waiting for `spec.controlPlane.startAt`. | **No action (wait)** for scheduled window, or clear/advance `spec.controlPlane.startAt` in Git to start immediately. |
| `UpgradingControlPlane` (`Progressing`) | `Previous CP prerequisite: ...` or `guest BeforeControlPlaneRequest: ...` | Schedule is open; re-verifying baseline CP, worker quiescence, and guest health right before patching `HostedCluster.spec.release.image`. | **No action (wait)** if transient; if guest virtualization reports outdated workloads or non-upgradeable HCO on EUS hop, align operator channel/CatalogSource. |
| `VerifyingControlPlane` (`Progressing`) | `Waiting for Control Plane components to complete rollout to <ver> (X/Y ready).` (plus `Management cluster resource pressure: ...` when `ManagementClusterResourcePressure=True`) | HyperShift is rolling out control-plane pods (`etcd`, `kube-apiserver`, `openshift-apiserver`, etc.). Transient `UnavailableReplicas` (`Degraded=True`) or brief API restarts are normal here; management-cluster scheduling starvation is surfaced directly when detected. | **No action (wait)** unless management-cluster resource pressure persists or `X/Y` stops advancing for >30–45m, in which case inspect `status.controlPlaneStatus.blockers` and hosting-cluster capacity. |
| `VerifyingControlPlane` (`Progressing`) | `waiting for latest version Completed history...` or `HostedCluster contains degraded condition...` or `guest IntermediateVerification / WorkerEntry: ...` | All CPCs reached `<ver>`, and guest CVO / in-tree `ClusterOperators` / OpenShift Virtualization are finishing operand convergence. | **No action (wait)** during normal CVO rollout. In EUS upgrades with OpenShift Virtualization, ensure the guest operator CatalogSource/Subscription is updated for the target minor so HCO becomes `Upgradeable` and healthy. |
| `UpgradingNodePools` (`Progressing`) | Pool `Scheduled` / `WaitingForGroup` / `WaitingForConcurrency` / `Upgrading` | Sequential worker rollout active. Pools wait for prior groups, group `startAt`, or `maxParallelNodePools` slots. | **No action (wait).** If a pool stays in `Upgrading` with `status.drainDiagnostics.messages`, inspect guest PDBs or non-migratable VMs blocking eviction. |
| `UpgradingNodePools` (`Progressing`) | Pool `Blocked`: `Paused by user...` / `Externally started or unproven worker rollout...` / `guest WorkerGuard: Unhealthy...` | That specific pool cannot be actuated yet (overall HCU remains `UpgradingNodePools` while other active pools finish). | Clear external `NodePool.spec.pausedUntil` if unintended, wait for external config rollout to quiesce, or resolve the degraded guest `ClusterOperator` / outdated VMI workloads shown in `status.guestAssessment.blockers`. |
| `Paused` (`Suspended`) | `Upgrade coordinator is paused via spec.pausedUntil.` | HUC is in observe-only mode (metrics, CPCs, and group labels still refresh; no downstream spec mutations occur; already-running HyperShift rollouts continue). | Wait for RFC3339 `spec.pausedUntil` expiry, or remove/set `spec.pausedUntil: "false"` in Git to resume `status.phaseBeforePause`. |
| `Blocked` (`Degraded`) | `Release payload safety gate blocked: ...` | Pull-secret, mirror (`ImageDigestMirrorSet`/`ICSP`), CA bundle (`additionalTrustBundle`), digest, or CPU architecture check failed. | Verify mirror sync for target/intermediate digest, `HostedCluster.spec.pullSecret` credentials, and `additionalTrustBundle` CA cert. HUC auto-retries every 30s. |
| `Blocked` (`Degraded`) | `Upgrade plan safety gate blocked: NodePool "..." references unknown group "..."` | A `NodePool` has an `upgrade.huc.0xshift.dev/group` label not listed in `spec.nodePoolGroups`. | Add the group to `spec.nodePoolGroups` or fix the `NodePool` label; HUC auto-recovers immediately via `NodePool` / HCU watch. |
| `Blocked` (`Degraded`) | `NodePool "..." worker <ver> violates n-3 skew...` or `Upgrade version safety gate blocked...` or `HostedCluster spec.autoNode (Karpenter) is unsupported...` | Planned release path violates monotonic semver, 1-minor hop limit, or HyperShift `n-3` worker skew, or `spec.controlPlaneRelease` / `spec.autoNode` is set. | Fix `targetReleaseImage` / `intermediateReleaseImage` in Git or upgrade lagging NodePools first; remove unsupported `HostedCluster.spec.controlPlaneRelease` or `spec.autoNode`. |
| `Blocked` (`Degraded`) | `Preflight Checks Blocked: ...` / `Pre-Step Health Gate Blocked CP Upgrade: ...` | Cluster had `Degraded=True`, `ClusterVersionFailing=True`, or `Available=False` **before** a new upgrade step was initiated. | Fix the pre-existing `HostedCluster` / guest `ClusterOperator` health issue first. Once healthy, HUC automatically resumes `status.phaseBeforeBlock`. |
| `Blocked` (`Degraded`) | `Worker NodePool prerequisite blocked: NodePool "<name>" ...` (`InfrastructureFailure`, `Invalid NodePool config`, `InPlace worker rollout failed`, `ValidReleaseImage=False`) | A `NodePool` reported a terminal CAPI `InfrastructureFailure` (e.g. cloud quota / invalid boot image), invalid config/tuning/release/platform condition, or corrupt/foreign pause lock prior to control-plane changes. | Fix the underlying `NodePool` / infrastructure error shown in `status.message` and `status.nodePoolStatuses[].blockers`. HUC retries automatically via `NodePool` watch and 30s heartbeat. |
| `Blocked` (`Degraded`) | `Control Plane Rollout Blocked: HostedCluster ...` (`ValidRelease*=False`, `ClusterVersionReleaseAccepted=False`, `ReconciliationActive=False`) | HyperShift or CVO explicitly rejected the release image/configuration, or `HostedCluster.spec.pausedUntil` paused HyperShift mid-rollout. | Unpause `HostedCluster.spec.pausedUntil` or point `HostedClusterUpgrade` to a valid release image. |
| `Completed` (`Healthy`) | `All upgrade steps successfully verified and completed.` | Control plane, guest `ClusterOperators`, OpenShift Virtualization, and all `NodePool`s are verified on `spec.targetReleaseImage`. | **Green steady state.** Keep CR in Git; bump `spec.targetReleaseImage` (and optional `intermediateReleaseImage`) to start the next upgrade cycle. |

Worker observations continue while an earlier control-plane gate is waiting or the coordinator is paused. Replans retain ownership of outstanding worker rollouts; recovered pools are evaluated against the current plan rather than retaining stale blockers or an old `Completed` target. Terminal worker failures take precedence over transient waits in the top-level blocker message. Resuming into a future control-plane schedule refreshes Machine drain counts instead of retaining the paused snapshot.

### Safety Features
- **Strict 1-Minor Jumps:** Validating webhooks reject any single step exceeding 1 minor version jump.
- **Worker Skew Protection (n-3):** Control plane upgrades halt if any worker NodePool is more than 3 minor versions behind the target release.
- **Self-Healing Skip:** If a cluster has already reached the intermediate release, HUC skips the redundant intermediate step and proceeds directly to the target release.
- **Lock Preservation:** If an SRE sets `spec.pausedUntil: "true"` on a NodePool manually, HUC preserves the user pause and will not unpause the pool when upgrades finish.
- **OpenShift Virtualization Gates:** If virtualization is detected, HUC ensures that operator versions align with OpenShift minor versions and that all VMs are ready for live migration before worker nodes drain. See [OpenShift Virtualization Assessment](virtualization-assessment.md).

---

## 8. Monitoring & Troubleshooting

### Tracking Upgrade Progress
Check status, node counts, and the `NODE-BLOCKERS` overview column via CLI:
```bash
oc get hostedclusterupgrade production-cluster-01 -n clusters
```
`NODE-BLOCKERS` summarizes whether worker pools or node drains are currently blocked (e.g. `None`, `1 node drain blocked (force in 18m)`, `1/2 pools blocked`, or `Drain eviction failing`).

View detailed component progress, per-pool CAPI `drains`, blockers, and guest assessments:
```bash
oc describe hostedclusterupgrade production-cluster-01 -n clusters
```

### Troubleshooting Blocked Node Drains
If a worker node drain stalls (e.g. due to `PodDisruptionBudget`s or non-migratable VMs):
1. **Quick CLI Overview:** `oc get hostedclusterupgrade <name> -n <ns>` surfaces blocked CAPI drains, blocked pools, or HCCO eviction failures directly in `NODE-BLOCKERS` and `STATUS-MESSAGE`.
2. **`Replace` Pools (`status.nodePoolStatuses[].drains`):** HUC inspects deleting CAPI `Machine` conditions (`DrainingSucceeded`, `PreDrainDeleteHookSucceeded`, `VolumeDetachSucceeded`), `nodeDrainStartTime`, and `NodePool.spec.nodeDrainTimeout` / `nodeVolumeDetachTimeout`, reporting the exact blocking pods/PDBs and `forceDrainAt` countdown per NodePool.
3. **`InPlace` Pools (`status.drainDiagnostics.messages`):** Upstream HyperShift `InPlace` upgrades drain via HCCO rather than CAPI `Machine` deletion (and upstream HCCO does not enforce `NodePool.spec.nodeDrainTimeout`); HUC surfaces active eviction failures from HCCO logs in `status.drainDiagnostics.messages` and `NODE-BLOCKERS`.
4. **OpenShift Virtualization:** Audit running VMs to ensure they have `evictionStrategy: LiveMigrate` and are not bound to local storage. See [Non-Migratable VMs](virtualization-assessment.md#non-migratable-vms-and-nodepool-drain-blockers).
### Observability & Dashboards
- **Grafana Dashboard:** Import [`docs/monitoring/grafana-dashboard.json`](monitoring/grafana-dashboard.json) to monitor fleet upgrades, phase progressions, and drain hints in real time.
- **Prometheus Alerts:** Pre-packaged alert rules notify SREs if an upgrade is blocked, credentials fail to rotate, or a node drain exceeds SLA thresholds. See [Monitoring & Alerting](monitoring.md).
