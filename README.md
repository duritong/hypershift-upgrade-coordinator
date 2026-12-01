# HyperShift Upgrade Coordinator

The **HyperShift Upgrade Coordinator** is an automation controller designed to help SRE teams upgrade large fleets of OpenShift Hosted Control Planes (HCP) in a safe, controlled, and highly observable manner. 

It manages the entire lifecycle of cluster upgrades—from preflight health checks, control plane multi-hop sequencing (such as Extended Update Support upgrades), worker node pool draining, to final verification—using standard Kubernetes Custom Resources (CRs) as the single source of truth.

---

## 🛠️ What the `HostedClusterUpgrade` CRD Enables

Upgrading a HyperShift cluster traditionally requires SREs to manually coordinate several low-level resources, pause NodePools to prevent version-skew breakage, sequentially edit images, and monitor drains. 

The `HostedClusterUpgrade` Custom Resource Definition (CRD) completely simplifies this. SREs define the **entire multi-step upgrade path once as a single declarative document** in Git, enabling:

*   **Disruption-Aware Step Scheduling:** Set separate earliest-start gates for control-plane and worker NodePool upgrades. Control-plane upgrades are typically less disruptive than worker drains, but are not guaranteed disruption-free: the HostedCluster release also updates guest-cluster operands, which worker schedules do not defer.
*   **Declarative EUS (Extended Update Support) Multi-Minor Jumps:** Declare a 2-minor version upgrade path (e.g., `4.12` -> `4.14` via EUS intermediate `4.13`) in a single field. The coordinator takes care of the sequential hops while keeping NodePools safely locked on the old version until the control plane reaches the final version.
*   **Group-Based Ordered Rollouts:** Group worker NodePools into sequential upgrade phases using labels (`upgrade.huc.0xshift.dev/group`), enforcing that critical infrastructure nodes upgrade and verify before general compute nodes are touched.
*   **Pool Concurrency Limits:** Cap concurrent NodePool rollouts within the active group via `rolloutPolicy.maxParallelNodePools` (default one). This is a pool count, not a node disruption or capacity budget; per-pool rollout settings, replica counts, workload placement, and PDBs still matter.
*   **Serialized Node Configuration & IDMS Rollouts:** Prevent multi-NodePool drain deadlocks (for example, a 3-node cluster split across 3 single-node AZ `NodePool`s draining all nodes at once when `MachineConfig`, `KubeletConfig`, `ContainerRuntimeConfig`, `PerformanceProfile`, `Tuned`, or `HostedCluster.spec.imageContentSources` changes). HUC snapshots plain source `ConfigMap`s into cluster-isolated `immutable: true` `ConfigMap`s (`<base>-huc-<10hex>`) with automatic garbage collection, locks all `NodePool`s before cluster-wide mirror updates, verifies CPO `ConfigMap` rendering, and rolls out pools one by one under `maxParallelNodePools`—both during version upgrades and on unchanged releases (`samePayload`).
*   **Granular Pause & Resume Support:** Features both coordinator-level pausing (via `pausedUntil`, which supports indefinite pausing with `"true"` or scheduled pausing with an RFC3339 timestamp) and object-level control using HyperShift's native `spec.pausedUntil` fields.
*   **Fleet-Wide Management & Dynamic Namespace Discovery:** Operates as a cluster-scoped fleet controller on the management cluster, automatically managing upgrades across dynamically provisioned clusters and their control planes, with optional namespace filtering via `--hosted-cluster-namespace`.
*   **Mandatory Scoped Guest Verification:** Fresh direct ClusterVersion, all-current-ClusterOperator, and OpenShift Virtualization evidence gates new actions and final completion, alongside management proofs. Scoped tokens are bootstrapped/rotated by an independent in-process controller. No check skips, exclusions or force/bypass flags are available; firing-alert querying remains deferred. See [Guest Cluster Observation](docs/guest-observation.md).
*   **GitOps & ArgoCD Friendly:** Merge upgrades upfront and stagger control-plane and worker-group starts. ArgoCD needs both `ignoreDifferences` and `RespectIgnoreDifferences=true` to preserve coordinator-owned live fields during later syncs; creation still applies bootstrap values from Git. See the [GitOps guide](docs/gitops.md).

---

## 📋 Declarative Usage Example

SREs simply commit a single manifest matching the target `HostedCluster` name and namespace to trigger a safe, observed rollout:

```yaml
apiVersion: upgrade.0xshift.dev/v1alpha1
kind: HostedClusterUpgrade
metadata:
  name: production-cluster-01       # Must match target HostedCluster name exactly
  namespace: clusters               # Must match target HostedCluster namespace
spec:
  # Desired final version tag + SHA-256 digest (Mandatory)
  targetReleaseImage: quay.io/openshift-release-dev/ocp-release:4.14.0-x86_64@sha256:e2c70fca183e380c6121a1c847806f11e839482123277235a8579db472b9ccf2

  # Optional EUS intermediate release hop tag + SHA-256 digest
  intermediateReleaseImage: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711

  # Earliest start for the Hosted Control Plane
  controlPlane:
    startAt: "2026-08-15T02:00:00Z"

  # Concurrency limits for NodePool unpausing
  rolloutPolicy:
    maxParallelNodePools: 1

  # Earliest-start gates for ordered NodePool rollout groups
  nodePoolGroups:
    - name: infra
      startAt: "2026-08-15T04:00:00Z"
    - name: compute
      startAt: "2026-08-15T05:00:00Z"
```

Update the existing upgrade CR for the next valid forward release—or keep `targetReleaseImage` at the running digest (`samePayload`) while updating `controlPlane.imageContentSources`, `nodePoolGroups[].config`/`tuningConfig`, `nodePoolConfigs[]`, or the contents of a referenced source `ConfigMap` in place to run a serialized configuration rollout; deletion and recreation are not required. For normal NodePool bootstrap, omit `pausedUntil`:
unannotated `"true"` pauses are user-owned and never automatically cleared. The
coordinator restores original pause values when releasing its locks, rather than
always setting `"false"`. Do not manage worker-lock annotation desired values in Git.

Keep pool membership and group labels stable and avoid external release writes or
lock removal during an active upgrade. Create new pools before starting or after
completion and lock release; mid-upgrade pool creation is outside the supported
workflow. Coordinator pause is observe-only, not quiescence: HyperShift rollouts
and guest operand updates already started can continue. See the
[ownership contract](docs/gitops.md#4-ownership-contract) for these operational
requirements and limitations.

Pause permits narrowly scoped renewal of an already-owned observer identity and
update of its existing delivery Secret, but no bootstrap, RBAC repair or missing
resource recreation. Credential maintenance continues after Completed; that
historical outcome is not a continuous guest-health promise.

---

## 👶 How the Coordinator Supervises the Upgrade Process

Once you apply a `HostedClusterUpgrade` CR, the coordinator acts as a vigilant, 24/7 SRE superviser, carrying the cluster safely through every stage of the lifecycle:

```
[Day 0: Apply CR] ──► [Preflight Gates] ──► [Scheduling Gate] ──► [Control Plane Rollout] ──► [Component Verification] ──► [Priority Serialized Rollout] ──► [Blocked Drain Log-Scraping] ──► [Verification & Completed]
```

1.  **Preflight Health Gates:**
    *   Verifies the cluster is not in its initial installation phase.
    *   Checks that there are no active `Failing` or `Degraded` conditions on the `HostedCluster`.
    *   *If unhealthy, the operator halts instantly and sounds the alarm (via Prometheus alerts).*
2.  **Scheduling Window Gate:**
    *   Reports count-downs and waits for earliest-start gates; these have no end time or automatic stop.
3.  **Control Plane Hops (EUS Hops):**
    *   Acquires owned locks on existing worker NodePools before control-plane changes, preserving independent user pauses. This is not continuous enforcement against new pools or external writes.
    *   Upgrades the control plane to the intermediate version first, verifies it, and only then proceeds to the final target version image.
    *   *Self-Healing Skip:* If the cluster is already running a newer version than the intermediate, the operator intelligently skips it.
4.  **Control Plane Verification:**
    *   Queries low-level `ControlPlaneComponent` (CPC) resources (etcd, apiserver, etc.).
    *   Demands that **100% of components** are both `Available=True` and `RolloutComplete=True` before touching any worker nodes.
5.  **Group-Serialized NodePool Rollouts:**
    *   Evaluates all associated NodePools, clustering them into spec-ordered rollout groups.
    *   Unpauses and upgrades groups sequentially, respecting your defined maximum parallelism limits.
6.  **Troubleshooting & Drain Supervising:**
    *   If a node drain stalls, the coordinator **scrapes the logs** of the `hosted-cluster-config-operator` (HCCO) inside the control plane.
    *   It reports best-effort cluster-level drain/eviction hints in `status.drainDiagnostics`, including collection availability. These logs do not establish NodePool or exact PDB ownership and never become per-pool blockers. Separate cluster-level metrics and alerts report observations and unavailable diagnostics.
7.  **Final Verification & Sign-off:**
    *   Ensures all control plane components and worker nodes are successfully running and verified on the target version.
    *   Transitions to `Completed`, records duration analytics, and silences active alerts.

---

## 📂 Documentation

Detailed designs, guides, and specifications can be found in the `docs/` folder:

* **[User Guide](docs/user-guide.md):** Step-by-step instructions on operator installation, triggering upgrades, configuring NodePool groups, [state-machine diagrams, status-message meanings, and green-path recovery actions](docs/user-guide.md#7-state-machine-status-messages--recovery-paths).
* **[GitOps Integration Guide](docs/gitops.md):** Detailed guide on deploying clusters and worker nodes via ArgoCD without reconciliation fights, complete with ignore-differences rules and custom health scripts.
* **[North Star Vision](docs/vision.md):** Proactive SRE vision, core pillars (staggered scheduling, zero-trust verification, readiness dashboards), and operational context.
* **[Architecture & Design Doc](docs/architecture.md):** Detailed explanation of the state machine scheduling gates, Extended Update Support (EUS) mechanics, group-based NodePool sequence unpausing, multi-namespace least-privilege security model, and pause/resume execution.
* **[CRD Specification](docs/crd.md):** The Custom Resource schema (`HostedClusterUpgrade`), including spec configuration knobs and status telemetry fields.
* **[Worker NodePool Assessment](docs/worker-assessment.md):** `Replace` vs `InPlace` completion criteria, CAPI revision parity, configuration/IDMS rollout baselines, and read-only drain telemetry.
* **[Guest Cluster Observation](docs/guest-observation.md):** Scoped access lifecycle, token rotation, and health assessment gates for in-tree ClusterOperators.
* **[OpenShift Virtualization Assessment](docs/virtualization-assessment.md):** Dedicated safety gates for OpenShift Virtualization health, version alignment, and live-migration readiness.
* **[Monitoring & Alerting](docs/monitoring.md):** Specification of Prometheus alerts (`PrometheusRule` custom resources) and SRE Grafana dashboard layouts.

---

## 🏗️ Technical Stack

The operator is built on standard Kubernetes operator tooling:
- **Language:** Go 1.26
- **Framework:** `operator-sdk` (using `controller-runtime` v0.24)
- **APIs Consumed:**
  - `hypershift.openshift.io/v1beta1` (`HostedCluster`, `NodePool`, `ControlPlaneComponent` imported directly via `github.com/openshift/hypershift/api/hypershift/v1beta1`)
- **Metrics:** Exposes Prometheus metrics via `/metrics` endpoint (such as active upgrade phase, duration, and blocked NodePool counts).

---

## 💻 Development & Updating CRDs

To keep test CRD definitions in sync with the upstream HyperShift project (`openshift/hypershift`):

```bash
# Fetch and update official HyperShift CRDs in test/crds/
make update-crds

# Run all unit and integration envtests
make test
```
