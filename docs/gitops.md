# GitOps & ArgoCD Integration Guide

When managing HyperShift clusters via GitOps, SRE teams declare the desired state of `HostedCluster` and `NodePool` resources in Git, while ArgoCD continuously reconciles the active cluster state to match. This document explains how to configure ArgoCD so that HUC can orchestrate upgrades without triggering reconciliation conflicts or accidental rollbacks.

---

## 1. The Reconciliation Conflict Problem

During an automated upgrade, HUC mutates live cluster resources:
1. **HostedCluster:** HUC updates `.spec.release.image` and `.spec.imageContentSources` during control plane rollouts.
2. **NodePool:** HUC manages worker locks using `.spec.pausedUntil` and updates `.spec.release.image`, `.spec.config`, and `.spec.tuningConfig` (pointing to HUC-managed immutable snapshot ConfigMaps) during worker rollouts.

If ArgoCD is configured with automatic synchronization without drift ignore rules, **it will detect these live mutations as out-of-sync drift and immediately revert them to the older versions declared in Git**, interrupting the upgrade.

### The Solution: `ignoreDifferences` & `RespectIgnoreDifferences=true`

To prevent ArgoCD from overwriting active upgrades:
- Use `ignoreDifferences` to tell ArgoCD to ignore coordinator-managed fields.
- Set `syncOptions: [RespectIgnoreDifferences=true]` so that automated or manual syncs do not overwrite these fields on existing resources.

*Note: On initial creation, ArgoCD still applies the bootstrap values declared in Git. After creation, release changes are coordinated through the `HostedClusterUpgrade` resource.*

---

## 2. ArgoCD Application Manifest Example

Configure your ArgoCD `Application` to ignore coordinator-managed release and pause fields:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: production-cluster-01
  namespace: argocd
spec:
  project: default
  source:
    repoURL: 'https://git.example.com/sre-fleet/clusters.git'
    targetRevision: HEAD
    path: clusters/production-cluster-01
  destination:
    server: 'https://kubernetes.default.svc'
    namespace: clusters
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    syncOptions:
      - RespectIgnoreDifferences=true
  
  # Ignore live mutations made by the HyperShift Upgrade Coordinator
  ignoreDifferences:
    # 1. Ignore release image and imageContentSources mutations on the HostedCluster spec
    - group: hypershift.openshift.io
      kind: HostedCluster
      jsonPointers:
        - /spec/release/image
        - /spec/imageContentSources

    # 2. Ignore release image, pause, and config mutations on the NodePool spec
    - group: hypershift.openshift.io
      kind: NodePool
      jsonPointers:
        - /spec/release/image
        - /spec/pausedUntil
        - /spec/config
        - /spec/tuningConfig
```

---

## 3. Git Repository Organization

Structure your GitOps repository folder (e.g. `clusters/production-cluster-01/`) with the following manifests:

### A. `hostedcluster.yaml` (Initial / Bootstrap State)
```yaml
apiVersion: hypershift.openshift.io/v1beta1
kind: HostedCluster
metadata:
  name: production-cluster-01
  namespace: clusters
spec:
  # Initial release image used for bootstrap
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
  # ... other HostedCluster configuration ...
```

### B. `nodepools.yaml` (Worker NodePools)
Assign each NodePool an upgrade group label (`upgrade.huc.0xshift.dev/group`). Do not configure `pausedUntil` in Git unless you intend to hold the pool indefinitely.

```yaml
apiVersion: hypershift.openshift.io/v1beta1
kind: NodePool
metadata:
  name: workers-infra
  namespace: clusters
  labels:
    upgrade.huc.0xshift.dev/group: "infra"
spec:
  clusterName: production-cluster-01
  replicas: 3
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
---
apiVersion: hypershift.openshift.io/v1beta1
kind: NodePool
metadata:
  name: workers-compute
  namespace: clusters
  labels:
    upgrade.huc.0xshift.dev/group: "compute"
spec:
  clusterName: production-cluster-01
  replicas: 6
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
```

### C. `upgrade.yaml` (Upgrade Coordinator Specification)
Commit this manifest to trigger and schedule the automated upgrade:

```yaml
apiVersion: upgrade.0xshift.dev/v1alpha1
kind: HostedClusterUpgrade
metadata:
  name: production-cluster-01       # Must match target HostedCluster name exactly
  namespace: clusters               # Must match target HostedCluster namespace
spec:
  targetReleaseImage: quay.io/openshift-release-dev/ocp-release:4.14.0-x86_64@sha256:e2c70fca183e380c6121a1c847806f11e839482123277235a8579db472b9ccf2
  intermediateReleaseImage: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711

  controlPlane:
    startAt: "2026-08-15T02:00:00Z"

  rolloutPolicy:
    maxParallelNodePools: 1

  nodePoolGroups:
    - name: infra
      startAt: "2026-08-15T04:00:00Z"
    - name: compute
      startAt: "2026-08-15T05:00:00Z"
```

---

## 4. Ownership Boundaries & Operational Guidelines

- **Creation vs. Delegation:** Git owns initial resource creation, plain source `ConfigMap`s, and non-delegated configuration. After resource creation, HostedCluster `spec.release.image` / `spec.imageContentSources` and NodePool `spec.release.image` / `spec.pausedUntil` / `spec.config` / `spec.tuningConfig` are managed by HUC.
- **HUC-Managed Snapshot ConfigMaps & Automatic Garbage Collection:** Declare standard, static, mutable `ConfigMap`s in `<hc_namespace>` in Git and reference their plain names in `HostedClusterUpgrade.spec.nodePoolGroups[].config` / `tuningConfig` or `spec.nodePoolConfigs[]` (immutable source `ConfigMap`s are also accepted). No `immutable: true`, Kustomize/Helm content-hash suffixes, or `argocd.argoproj.io/sync-options: Prune=false` annotations are required in Git. HUC watches source `ConfigMap` metadata (`OnlyMetadata`), validates their `config` / `tuning` YAML payloads, persists write-ahead snapshot names in `status.managedConfigMaps`, and materializes cluster-isolated `immutable: true` snapshot `ConfigMap`s (`<base>-huc-<10hex>`, labeled `upgrade.huc.0xshift.dev/managed-config-snapshot=true` and annotated `upgrade.huc.0xshift.dev/owner=<ns>/<name>`, `upgrade.huc.0xshift.dev/source-configmap=<source>`). After adoption completes, managed `NodePool.spec.config` and `spec.tuningConfig` references point to HUC's immutable snapshots, isolating those pools from in-place source edits until HUC coordinates their rollout. Before adoption completes—including during installation, pauses, blocked states, and scheduled waits—pools may still reference mutable sources directly; editing those sources can trigger uncoordinated HyperShift rollouts. Once all `NodePool`s converge (`Completed`), HUC automatically deletes superseded snapshot `ConfigMap`s no longer referenced by any cluster `NodePool` and prunes `status.managedConfigMaps`; on `HostedClusterUpgrade` deletion, unused snapshots are deleted while active snapshots referenced by live `NodePool`s remain intact.
- **Helm Chart Integration (e.g. `hosted-cluster` fleet Helm chart):**
  - **IDMS Mirrors:** Render `HostedCluster.spec.imageContentSources` from values (e.g. `.Values.idms_mirrors`), and render the same list under `HostedClusterUpgrade.spec.controlPlane.imageContentSources`. With `RespectIgnoreDifferences=true`, automated updates from mirror pipelines update HCU while ArgoCD leaves the live HostedCluster alone until HUC coordinates the rollout.
  - **Node ConfigMaps:** Render static `ConfigMap`s with plain names in `<hc_namespace>`—no Helm content-hashing helpers (`sha256sum`), `immutable: true`, or `Prune=false` annotations needed—and reference those plain names in the initial `NodePool.spec.config` / `spec.tuningConfig` and in `HostedClusterUpgrade.spec.nodePoolGroups[].config` / `tuningConfig` (or `spec.nodePoolConfigs[]` if overridden). After adoption reaches `Completed`, Helm value changes may update the source `ConfigMap` in place while ArgoCD ignores NodePool drift (`/spec/config`, `/spec/tuningConfig`); HUC observes the metadata update, creates a new `<base>-huc-<10hex>` immutable snapshot, drives the group rollout on schedule, and garbage-collects the superseded snapshot automatically.
- **Brownfield Cluster Adoption:** Existing clusters with static `ConfigMap`s and live workloads can be adopted with zero downtime, zero node restarts, and zero manual `oc annotate` or orphan cleanup:
  1. Keep existing static `ConfigMap` templates and payloads unchanged in Git (mutable or immutable; no `immutable: true` conversion or `Prune=false` annotation needed). Do not combine adoption with configuration changes.
  2. Configure the full Section 2 ArgoCD `ignoreDifferences` set (`/spec/release/image`, `/spec/pausedUntil`, `/spec/config`, and `/spec/tuningConfig` on `NodePool`; `/spec/release/image` and `/spec/imageContentSources` on `HostedCluster`) with `RespectIgnoreDifferences=true`.
  3. Populate `HostedClusterUpgrade` with `targetReleaseImage` matching the running release (`samePayload`) and reference existing plain `ConfigMap` names / IDMS mirrors. Leave group `startAt` timestamps unset or already elapsed for initial adoption; future group gates delay snapshot alignment and retain temporary worker pause locks.
  4. Wait for `Completed`: HUC snapshots the unchanged source payloads, aligns managed `NodePool.spec.config` / `spec.tuningConfig` to those snapshots (preserving HyperShift's rendered rollout hash so zero nodes drain or restart), and records `status.completedPlanHash`.
  5. Only after adoption completes, configure schedules for subsequent rollouts and commit in-place source edits. Apply this ordering to newly provisioned pools as well.
- **Bootstrapping & Future Upgrades:** A `HostedClusterUpgrade` manifest can be committed alongside initial cluster resources targeting the cluster's initial release image (same version and exact digest). Render the required initial NodePool config references, keep source payloads unchanged through installation and snapshot adoption, and leave `nodePoolGroups[].startAt` unset or already elapsed until initial snapshot adoption reaches `Completed` (future group `startAt` timestamps hold pools behind temporary `spec.pausedUntil="true"` locks while waiting to align plain source references to `<base>-huc-<10hex>` snapshots). HUC does not mutate installing clusters, and verifies and adopts the existing control plane without rewriting it. Already-aligned NodePools adopt identical-payload snapshots without node drains or restarts; lagging pools upgrade under their group schedule and concurrency limit. To execute a subsequent upgrade or scheduled config change after `Completed`, update `targetReleaseImage` (and optional `intermediateReleaseImage`), group schedules, or source `ConfigMap` contents in the existing manifests; the CR need not be recreated.
- **NodePool Membership:** Keep NodePool membership and group labels stable during active rollouts. New NodePools should be provisioned before an upgrade starts or after it finishes.
- **Independent User Pauses:** If an SRE sets `spec.pausedUntil: "true"` on a NodePool manually, HUC preserves this pause and will not unpause the pool upon completing other rollouts.

## 5. ArgoCD Custom Lua Health Check

By default, ArgoCD has no built-in health assessment for `HostedClusterUpgrade` and cannot distinguish active rollouts, scheduled waits (`Progressing`), coordinator pauses (`Suspended`), or blocked gates (`Degraded`).

Following the [Argo CD Resource Health Guidelines](https://argo-cd.readthedocs.io/en/stable/operator-manual/health/#guidelines-for-writing-good-health-checks), the Lua health check inspects:
- `metadata.deletionTimestamp` and the `upgrade.huc.0xshift.dev/worker-locks` finalizer for terminating resources (`deletionMessage`).
- `status.observedGeneration` and condition `observedGeneration` against `metadata.generation` so Day-2 spec updates do not flap `Healthy` on stale status from an earlier completed upgrade.
- Standard Kubernetes `status.conditions` (`Failing`, `Progressing`, `Ready`) and pause reason/phase (`Paused` -> `Suspended`), using only base/table Lua primitives compatible with Argo CD's default sandbox (`useOpenLibs: false`).

### A. OpenShift GitOps / Argo CD Operator (`ArgoCD` CR)

When Argo CD is managed by the Argo CD Operator or Red Hat OpenShift GitOps (`argoproj.io/v1beta1`), configure `spec.resourceHealthChecks` on the `ArgoCD` CR. Do **not** use the removed `spec.resourceCustomizations` field (unsupported since Argo CD Operator v0.8.0) or edit `argocd-cm` directly (overwritten by the operator):

```yaml
apiVersion: argoproj.io/v1beta1
kind: ArgoCD
metadata:
  name: openshift-gitops
  namespace: openshift-gitops
spec:
  resourceHealthChecks:
    - group: upgrade.0xshift.dev
      kind: HostedClusterUpgrade
      check: |
        local function nonEmpty(msg, fallback)
          if msg ~= nil and msg ~= "" then
            return msg
          end
          return fallback
        end

        if obj.metadata ~= nil and obj.metadata.deletionTimestamp ~= nil then
          local hs = {}
          hs.status = "Progressing"
          local msg = "Deleting HostedClusterUpgrade"
          if obj.metadata.finalizers ~= nil then
            for _, f in ipairs(obj.metadata.finalizers) do
              if f == "upgrade.huc.0xshift.dev/worker-locks" then
                msg = msg .. ": restoring coordinator-owned NodePool pause locks (" .. f .. ")"
              end
            end
          end
          hs.message = msg
          hs.deletionMessage = msg
          return hs
        end

        local hs = {}
        if obj.status ~= nil then
          if obj.metadata ~= nil and obj.metadata.generation ~= nil then
            if obj.status.observedGeneration ~= nil and obj.status.observedGeneration < obj.metadata.generation then
              hs.status = "Progressing"
              hs.message = "Waiting for upgrade spec update to be observed"
              return hs
            end
          end

          if obj.status.conditions ~= nil then
            local ready = nil
            local progressing = nil
            local failing = nil
            for _, condition in ipairs(obj.status.conditions) do
              if condition.type == "Ready" then
                ready = condition
              elseif condition.type == "Progressing" then
                progressing = condition
              elseif condition.type == "Failing" then
                failing = condition
              end
            end

            if ready ~= nil and obj.metadata ~= nil and obj.metadata.generation ~= nil then
              if ready.observedGeneration ~= nil and ready.observedGeneration < obj.metadata.generation then
                hs.status = "Progressing"
                hs.message = "Waiting for upgrade spec update to be observed"
                return hs
              end
            end

            if failing ~= nil and failing.status == "True" then
              hs.status = "Degraded"
              hs.message = nonEmpty(failing.message, nonEmpty(obj.status.message, "Upgrade is blocked."))
              return hs
            end

            if ready ~= nil and ready.reason == "Paused" then
              hs.status = "Suspended"
              hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade coordinator is paused."))
              return hs
            end

            if progressing ~= nil and progressing.status == "True" then
              hs.status = "Progressing"
              hs.message = nonEmpty(progressing.message, nonEmpty(obj.status.message, "Upgrade is in progress."))
              return hs
            end

            if ready ~= nil and ready.status == "True" then
              hs.status = "Healthy"
              hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade completed successfully."))
              return hs
            end
          end

          if obj.status.observedGeneration ~= nil then
            if obj.status.phase == "Blocked" then
              hs.status = "Degraded"
              hs.message = nonEmpty(obj.status.message, "Upgrade is blocked.")
              return hs
            end
            if obj.status.phase == "Paused" then
              hs.status = "Suspended"
              hs.message = nonEmpty(obj.status.message, "Upgrade coordinator is paused.")
              return hs
            end
            if obj.status.phase == "Completed" then
              hs.status = "Healthy"
              hs.message = nonEmpty(obj.status.message, "Upgrade completed successfully.")
              return hs
            end
            if obj.status.phase ~= nil and obj.status.phase ~= "" then
              hs.status = "Progressing"
              hs.message = nonEmpty(obj.status.message, "Upgrade is in progress.")
              return hs
            end
          end
        end

        hs.status = "Progressing"
        hs.message = "Initializing upgrade coordinator..."
        return hs
```

### B. Standalone Argo CD (`argocd-cm` ConfigMap)

On standalone Argo CD installations not managed by `argocd-operator`, register the same Lua script under the per-resource key `resource.customizations.health.upgrade.0xshift.dev_HostedClusterUpgrade` in `argocd-cm` (rather than the legacy `resource.customizations` subkey map):

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: argocd-cm
  namespace: argocd
data:
  resource.customizations.health.upgrade.0xshift.dev_HostedClusterUpgrade: |
    local function nonEmpty(msg, fallback)
      if msg ~= nil and msg ~= "" then
        return msg
      end
      return fallback
    end

    if obj.metadata ~= nil and obj.metadata.deletionTimestamp ~= nil then
      local hs = {}
      hs.status = "Progressing"
      local msg = "Deleting HostedClusterUpgrade"
      if obj.metadata.finalizers ~= nil then
        for _, f in ipairs(obj.metadata.finalizers) do
          if f == "upgrade.huc.0xshift.dev/worker-locks" then
            msg = msg .. ": restoring coordinator-owned NodePool pause locks (" .. f .. ")"
          end
        end
      end
      hs.message = msg
      hs.deletionMessage = msg
      return hs
    end

    local hs = {}
    if obj.status ~= nil then
      if obj.metadata ~= nil and obj.metadata.generation ~= nil then
        if obj.status.observedGeneration ~= nil and obj.status.observedGeneration < obj.metadata.generation then
          hs.status = "Progressing"
          hs.message = "Waiting for upgrade spec update to be observed"
          return hs
        end
      end

      if obj.status.conditions ~= nil then
        local ready = nil
        local progressing = nil
        local failing = nil
        for _, condition in ipairs(obj.status.conditions) do
          if condition.type == "Ready" then
            ready = condition
          elseif condition.type == "Progressing" then
            progressing = condition
          elseif condition.type == "Failing" then
            failing = condition
          end
        end

        if ready ~= nil and obj.metadata ~= nil and obj.metadata.generation ~= nil then
          if ready.observedGeneration ~= nil and ready.observedGeneration < obj.metadata.generation then
            hs.status = "Progressing"
            hs.message = "Waiting for upgrade spec update to be observed"
            return hs
          end
        end

        if failing ~= nil and failing.status == "True" then
          hs.status = "Degraded"
          hs.message = nonEmpty(failing.message, nonEmpty(obj.status.message, "Upgrade is blocked."))
          return hs
        end

        if ready ~= nil and ready.reason == "Paused" then
          hs.status = "Suspended"
          hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade coordinator is paused."))
          return hs
        end

        if progressing ~= nil and progressing.status == "True" then
          hs.status = "Progressing"
          hs.message = nonEmpty(progressing.message, nonEmpty(obj.status.message, "Upgrade is in progress."))
          return hs
        end

        if ready ~= nil and ready.status == "True" then
          hs.status = "Healthy"
          hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade completed successfully."))
          return hs
        end
      end

      if obj.status.observedGeneration ~= nil then
        if obj.status.phase == "Blocked" then
          hs.status = "Degraded"
          hs.message = nonEmpty(obj.status.message, "Upgrade is blocked.")
          return hs
        end
        if obj.status.phase == "Paused" then
          hs.status = "Suspended"
          hs.message = nonEmpty(obj.status.message, "Upgrade coordinator is paused.")
          return hs
        end
        if obj.status.phase == "Completed" then
          hs.status = "Healthy"
          hs.message = nonEmpty(obj.status.message, "Upgrade completed successfully.")
          return hs
        end
        if obj.status.phase ~= nil and obj.status.phase ~= "" then
          hs.status = "Progressing"
          hs.message = nonEmpty(obj.status.message, "Upgrade is in progress.")
          return hs
        end
      end
    end

    hs.status = "Progressing"
    hs.message = "Initializing upgrade coordinator..."
    return hs
```

### Verification

Run `go test ./internal/controller -run '^(TestHostedClusterUpgradeSamples|TestArgoCDHealthCheckEdgeCases)$' -count=1` to validate every sample manifest in `internal/controller/testdata/samples/` against strict Go deserialization, the generated CRD OpenAPI v3 schema, and Argo CD's restricted Lua sandbox (`useOpenLibs: false`).
