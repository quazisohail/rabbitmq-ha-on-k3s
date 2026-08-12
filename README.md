# Highly Available RabbitMQ on k3s (Resource-Constrained Edition)

A step-by-step guide to deploying a 3-node, quorum-queue-backed RabbitMQ cluster on k3s inside a **hard ceiling of 3 GB RAM / 2 CPU cores / 1 GB disk**, using the Bitnami RabbitMQ Helm chart.

> **Assumption stated up front:** the 3 GB RAM / 2 CPU / 1 GB disk ceiling is treated as the budget available *to the RabbitMQ workload's persistent storage and pod resource requests/limits*, not the entire physical node (the node also needs headroom for the OS, kubelet, containerd, and k3s system pods, which is accounted for separately below). If your 1 GB figure actually means "1 GB of disk exists on the whole machine," stop here — that's below what k3s itself needs to boot, and no tuning of RabbitMQ will fix it.

---

## Table of Contents

1. [Architecture & Data Flow](#architecture--data-flow)
2. [Prerequisites](#prerequisites)
3. [Deployment Steps](#deployment-steps)
4. [Validation Test](#validation-test)
5. [Cleanup Steps](#cleanup-steps)
6. [Appendix: Troubleshooting Quick Reference](#appendix-troubleshooting-quick-reference)

---

## Architecture & Data Flow

### Why quorum queues, not classic mirrored queues

RabbitMQ has two historical approaches to replicating queue data across nodes:

| | Classic Mirrored Queues (`ha-mode`) | Quorum Queues |
|---|---|---|
| Replication algorithm | Custom master/mirror sync | Raft consensus |
| Status | Deprecated; removed as of RabbitMQ 4.0 | Recommended default since RabbitMQ 3.8+ |
| Resource behavior under memory pressure | Mirrors can silently fall behind or flap under load, using unpredictable extra memory | Predictable, bounded log-based replication; leaner per-queue overhead |
| Failure recovery | Ad-hoc mirror promotion, historically prone to data loss on network partitions | Formal majority-vote leader election with durability guarantees |

Given the hard ceiling here, **quorum queues are the correct choice**: they are the actively maintained, resource-predictable mechanism, and classic mirroring is being phased out of the product entirely. This deployment sets `default_queue_type = quorum` so every queue created without an explicit type is automatically a quorum queue — no producer-side code changes required.

### How the cluster forms

- The chart deploys RabbitMQ as a **StatefulSet** with 3 replicas (`rabbitmq-0`, `rabbitmq-1`, `rabbitmq-2`), each with a stable network identity and its own PVC.
- Each pod enables the `rabbitmq_peer_discovery_k8s` plugin. On boot, a node queries the Kubernetes API (via a chart-managed ServiceAccount/Role — no manual RBAC needed) through the headless service `rabbitmq-headless` to find its peers by label, then joins the existing Mnesia/Khepri metadata cluster.
- Stable pod identity matters here: if a pod is rescheduled after a crash, it comes back as the *same* node name and reattaches to the *same* PVC, so it rejoins the cluster instead of appearing as a brand-new, empty node.

### How a queue elects a leader and replicates data

Each quorum queue is backed by a **Raft group** spread across the 3 cluster members (with 3 nodes, replication factor = 3 by default: 1 leader + 2 followers).

1. **Publish:** A producer connects to *any* node (client connections are spread across all 3 pods by the `rabbitmq` ClusterIP Service). RabbitMQ internally forwards the publish to whichever node holds the leader replica for that queue — the client never needs to know or care which physical node that is.
2. **Commit:** The leader appends the message to its Raft log and replicates it to the followers. The publish is only confirmed back to the producer once a **majority** of replicas (2 of 3) have persisted it — this is what makes the message durable against a single node loss.
3. **Consume:** Consumers likewise connect through the Service; RabbitMQ routes their `basic.consume` to the leader, which streams messages to them.
4. **Leader loss / failover:** If the node holding the leader replica dies (pod eviction, OOM kill, node reboot), the two remaining followers detect the missing heartbeat and run a Raft election. Because 2 of 3 nodes are still present (a majority), a new leader is elected automatically, typically within a few seconds. Clients reconnect (standard AMQP client behavior) and resume publishing/consuming against the new leader with **no data loss**, since only already-majority-committed messages were ever acknowledged.
5. **Split-brain protection:** `clustering.partitionHandling` is set to `pause_minority`. If the cluster splits into a 2-node and a 1-node partition, the 1-node minority pauses itself rather than continuing to accept writes — preventing two divergent copies of the same queue from being written to independently.

```mermaid
flowchart LR
    Producer["Producer App"] -->|"AMQP 5672\nvia k8s Service"| SVC(("rabbitmq\nClusterIP Service"))
    SVC --> N0["rabbitmq-0\n(Quorum Leader)"]
    SVC --> N1["rabbitmq-1\n(Follower)"]
    SVC --> N2["rabbitmq-2\n(Follower)"]
    N0 <-->|"Raft log\nreplication"| N1
    N0 <-->|"Raft log\nreplication"| N2
    N0 -->|"AMQP delivery"| Consumer["Consumer App"]

    subgraph k3s["k3s Node"]
      N0
      N1
      N2
    end
```

### Where storage HA actually comes from (important on k3s)

k3s ships its own dynamic provisioner, **local-path-provisioner**, exposed as the `local-path` StorageClass. It's the only realistic option inside a 1 GB disk budget — installing a distributed storage layer like Longhorn or Ceph would consume more RAM/CPU than this entire cluster has to give. The trade-off: `local-path` volumes are **host-path-backed and node-local**, not replicated by the storage layer itself.

This is precisely why the durability story above matters: **redundancy in this design comes from RabbitMQ's own Raft replication across 3 independent PVCs, not from the storage layer.** If you lost the underlying disk of `rabbitmq-1`, you lose that pod's local copy — but the data still exists, fully intact, on `rabbitmq-0` and `rabbitmq-2`.

### Resource budget breakdown

| Consumer | Memory | CPU | Disk |
|---|---|---|---|
| k3s system reserve (kubelet, containerd, coredns, local-path-provisioner, OS buffer) | ~1872 Mi headroom left unused below | ~800 m headroom left unused below | ~274 Mi headroom left unused below |
| RabbitMQ × 3 pods — **requests** | 200Mi × 3 = 600Mi | 150m × 3 = 450m | — |
| RabbitMQ × 3 pods — **limits** | 400Mi × 3 = **1200Mi** | 400m × 3 = **1200m** | 250Mi × 3 = **750Mi** (PVCs) |
| **Ceiling** | 3072Mi (3Gi) | 2000m (2 cores) | 1024Mi (1Gi) |
| **Headroom left for system/OS** | 1872Mi (61%) | 800m (40%) | 274Mi (27%) |

This deliberately does **not** max out the box: RabbitMQ's limits consume well under half of the stated ceiling, leaving generous headroom for the k3s control plane and to avoid tripping kubelet's node-pressure eviction thresholds. This sizing is intentionally scoped for **development, testing, and light/edge workloads** — modest queue counts and message rates — not high-throughput production traffic. If you need more throughput, the numbers below are your levers to raise, in this order: `resources.limits.memory`, `persistence.size`, then `resources.limits.cpu`.

---

## Prerequisites

| Tool | Why it's needed |
|---|---|
| A running k3s cluster (v1.23+) | The target environment. Single-node is fine and is what this guide assumes. |
| `kubectl` (matching your k3s version) | Talks to the k3s API server to create namespaces, apply manifests, and inspect pods. k3s bundles its own `kubectl` at `/usr/local/bin/kubectl` if you don't have one. |
| `helm` v3.8.0+ | Installs the RabbitMQ chart. v3.8+ is required specifically because this guide uses **OCI-based** chart pulls (see note below), which older Helm versions don't support. |
| `curl` | Used in the validation step to talk to the RabbitMQ Management HTTP API directly, without needing an AMQP client library installed anywhere. |
| `jq` (optional) | Makes the JSON output of the validation `curl` commands readable. Not required — you can eyeball raw JSON instead. |

> **Note on the Bitnami chart repository (2025–2026 change you should know about):** As of late August 2025, Bitnami stopped serving its charts through the classic `helm repo add bitnami https://charts.bitnami.com/bitnami` repository. Charts are now pulled directly as **OCI artifacts**, and the free tier of container images is limited to the `latest` tag (older pinned image versions were moved to an unsupported `bitnamilegacy` registry). This guide's commands already use the current OCI-based syntax (`oci://registry-1.docker.io/bitnamicharts/rabbitmq`) — if you find older tutorials online using `helm repo add`, they are out of date and will fail.

---

## Deployment Steps

### Step 0 (Optional but strongly recommended) — Reclaim resources from k3s's built-in extras

k3s ships with Traefik (ingress controller), ServiceLB, and metrics-server enabled by default. None of them are needed for this deployment, and on a 3 GB/2-core box every one of them is memory and CPU you'd rather give to RabbitMQ.

**If you're installing k3s fresh:**

```bash
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable traefik --disable servicelb --disable metrics-server" sh -
```
*What it does:* installs k3s with those three components disabled at the source, so they never start consuming resources in the first place.
*Why:* Traefik and ServiceLB serve no purpose for a ClusterIP/port-forward-based setup like this one, and metrics-server (used for `kubectl top`) alone can cost tens of MB of RAM you don't have to spare.

**If k3s is already running,** check the current service definition before editing it, since the exact binary path can vary by install method:

```bash
sudo systemctl cat k3s
```
*What it does:* prints the current systemd unit for k3s so you know the exact `ExecStart` line to override.
*Why:* avoids blindly guessing a path and breaking the service.

Then create an override with the same flags:

```bash
sudo systemctl edit k3s
```
Add (adjusting the binary path to match what you saw above):
```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/k3s server --disable traefik --disable servicelb --disable metrics-server
```
```bash
sudo systemctl daemon-reload && sudo systemctl restart k3s
```
*What it does:* clears the original `ExecStart` (the empty `ExecStart=` line is required by systemd to reset it) and replaces it with the same command plus the disable flags, then reloads and restarts.
*Why:* frees up the RAM/CPU those components were using, and does so without a full reinstall.

Since `metrics-server` is now disabled, don't rely on `kubectl top node`/`kubectl top pod` — use Step 2 below instead.

### Step 1 — Confirm the node actually has the capacity you think it has

```bash
kubectl describe node | grep -A 10 "Allocated resources"
```
*What it does:* shows current CPU/memory requests and limits already claimed on the node by every existing pod, without depending on metrics-server.
*Why:* you're about to add ~450m CPU / 600Mi memory of *requests* — this confirms there's room before you spend time debugging a `Pending` pod later.

### Step 2 — Create a dedicated namespace

```bash
kubectl create namespace rabbitmq
```
*What it does:* creates an isolated namespace for every object this deployment creates.
*Why:* namespace isolation lets you apply a `ResourceQuota` scoped only to RabbitMQ (Step 3) and makes teardown (Step 5 of Cleanup) a single command instead of hunting down individual objects.

### Step 3 — Apply a ResourceQuota to hard-enforce the ceiling

Helm values (Step 5) set sane *per-pod* requests/limits, but nothing stops a future `helm upgrade` or a typo from quietly exceeding your actual box. A `ResourceQuota` is a Kubernetes-native, API-server-enforced backstop that makes that impossible — any object that would push the namespace over these numbers gets rejected outright, not silently OOM-killed later.

Save this as `resource-quota.yaml`:

```yaml
apiVersion: v1
kind: ResourceQuota
metadata:
  name: rabbitmq-quota
  namespace: rabbitmq
spec:
  hard:
    requests.cpu: "1500m"        # leaves ~500m of the 2-core node free for k3s system pods
    requests.memory: "2200Mi"    # leaves ~872Mi of the 3Gi node free for k3s system pods
    limits.cpu: "1800m"          # leaves ~200m of hard ceiling as an absolute backstop
    limits.memory: "2800Mi"      # leaves ~272Mi of hard ceiling as an absolute backstop
    requests.storage: "900Mi"    # leaves ~124Mi of the 1Gi disk budget free
    persistentvolumeclaims: "4"  # 3 for the StatefulSet + 1 spare for a PVC replacement
    pods: "6"                    # 3 RabbitMQ pods + headroom for a rolling-update surge pod + a temp test pod
```

```bash
kubectl apply -f resource-quota.yaml
```
*What it does:* applies the quota object to the `rabbitmq` namespace.
*Why:* enforces the 3 GB/2-core/1 GB constraint at the Kubernetes API level, independent of whether the Helm values are ever changed later.

### Step 4 — Pull the RabbitMQ chart and inspect its defaults (optional but recommended)

```bash
helm show values oci://registry-1.docker.io/bitnamicharts/rabbitmq > /tmp/rabbitmq-chart-defaults.yaml

cat /tmp/rabbitmq-chart-defaults.yaml
```
*What it does:* downloads the chart's full default `values.yaml` without installing anything, so you can diff it against the overrides below.
*Why:* Bitnami chart parameter names can shift between versions; this lets you confirm the keys used below (`resources`, `persistence.size`, `extraConfiguration`, `memoryHighWatermark.*`, `clustering.partitionHandling`) still exist in whatever chart version Helm resolves for you before you commit to a full install.

### Step 5 — Write the tuned `values.yaml`

This is the file that enforces every resource constraint in this guide.

```yaml
## values.yaml — tuned for a 3GB RAM / 2 CPU / 1GB disk k3s box

replicaCount: 3

## Auto-generate a strong random password and Erlang cookie rather than
## hardcoding secrets in this file. Retrieved in the Validation section below.
auth:
  username: admin

## Parallel pod startup avoids a documented Bitnami/RabbitMQ deadlock where
## OrderedReady + a readiness probe that waits for a fully-booted node can
## cause the StatefulSet to hang waiting on pod 0 to become Ready before
## pod 1 is even scheduled -- which itself can't happen until its peers
## (pod 1, pod 2) are reachable. Parallel breaks that circular wait.
podManagementPolicy: Parallel

clustering:
  # 3 nodes: minority = 1 node. If a network split isolates 1 node from the
  # other 2, the isolated minority pauses itself instead of accepting writes
  # that the majority side can't see -- preventing split-brain divergence.
  partitionHandling: pause_minority

## --- The core resource ceiling enforcement ---
resources:
  requests:
    memory: 200Mi
    cpu: 150m
  limits:
    memory: 400Mi
    cpu: 400m
# NOTE: setting `resources` explicitly (above) makes the chart ignore its
# built-in `resourcesPreset` sizing automatically -- no need to set both.

persistence:
  enabled: true
  storageClass: "local-path"   # k3s's built-in provisioner; nothing extra to install
  size: 250Mi
  accessModes:
    - ReadWriteOnce

## Flow-control before the hard OOM kill, not after.
## relative 0.6 of a 400Mi limit = ~240Mi high-watermark trigger point,
## leaving ~160Mi of buffer before the 400Mi container limit is hit.
memoryHighWatermark:
  enabled: true
  type: relative
  value: 0.6

## Extra rabbitmq.conf lines appended to the chart's generated config.
extraConfiguration: |
  # Every queue created without an explicit type becomes a quorum queue --
  # the resource-predictable, actively-maintained replication mechanism.
  default_queue_type = quorum
  # Disk alarm trips well before the 250Mi PVC is actually full, but low
  # enough that it doesn't trigger prematurely and block publishers.
  disk_free_limit.absolute = 50MB

## Metrics/Prometheus exporter costs an extra process + memory we can't spare
## for a resource-constrained cluster that isn't being scraped by Prometheus.
metrics:
  enabled: false

## Slightly more patient probes: on a CPU-limited (400m) node, the Erlang VM
## and cluster join can take longer than the chart's defaults assume,
## especially the first time all 3 pods boot in parallel and compete for CPU.
readinessProbe:
  enabled: true
  initialDelaySeconds: 30
  periodSeconds: 30
  timeoutSeconds: 20
livenessProbe:
  enabled: true
  initialDelaySeconds: 120
  periodSeconds: 30
  timeoutSeconds: 20

## Default is already "soft" -- explicit here for clarity. On a single-node
## k3s box there's nowhere else to schedule to anyway, so this must stay
## "soft" (never "hard") or all 3 pods can't co-locate on the one node.
podAntiAffinityPreset: soft
```

```bash
[root@localhost rabbitmq]# helm install rabbitmq oci://registry-1.docker.io/bitnamicharts/rabbitmq   --version 16.0.14   -n rabbitmq --set image.repository=bitnamilegacy/rabbitmq   --set global.security.allowInsecureImages=true -f values.yaml

[root@localhost rabbitmq]# helm list -n rabbitmq
NAME            NAMESPACE       REVISION        UPDATED                                 STATUS          CHART               APP VERSION
rabbitmq        rabbitmq        1               2026-08-12 10:55:34.520646434 +0530 IST deployed        rabbitmq-16.0.14    4.1.3
[root@localhost rabbitmq]#

[root@localhost rabbitmq]# kubectl get all -n rabbitmq
NAME             READY   STATUS    RESTARTS   AGE
pod/rabbitmq-0   1/1     Running   0          4m44s
pod/rabbitmq-1   1/1     Running   0          4m44s
pod/rabbitmq-2   1/1     Running   0          4m44s

NAME                        TYPE        CLUSTER-IP      EXTERNAL-IP   PORT(S)                                 AGE
service/rabbitmq            ClusterIP   10.43.137.219   <none>        5672/TCP,4369/TCP,25672/TCP,15672/TCP   4m44s
service/rabbitmq-headless   ClusterIP   None            <none>        4369/TCP,5672/TCP,25672/TCP,15672/TCP   4m44s

NAME                        READY   AGE
statefulset.apps/rabbitmq   3/3     4m44s
[root@localhost rabbitmq]#


```
*What it does:* installs the chart under the release name `rabbitmq` into the `rabbitmq` namespace, applying every override above.
*Why:* this is the single command that actually creates the StatefulSet, headless + ClusterIP Services, Secret (with the generated password/cookie), ServiceAccount/RBAC for peer discovery, PodDisruptionBudget, and NetworkPolicy — all pre-shaped to fit inside the resource ceiling.

> Want a fully reproducible install? Add `--version X.Y.Z` using a version you confirmed with `helm show chart oci://registry-1.docker.io/bitnamicharts/rabbitmq`. This guide omits a pinned version deliberately since chart releases move fast — always verify the current version before pinning it for production use.

### Step 6 — Watch the rollout

```bash
kubectl get pods -n rabbitmq -w
```
*What it does:* streams pod status changes live. Expect to see `rabbitmq-0`, `rabbitmq-1`, `rabbitmq-2` move `Pending → ContainerCreating → Running` (all three roughly in parallel, thanks to `podManagementPolicy: Parallel`), then flip to `1/1 Ready` once each passes its readiness probe.
*Why:* confirms the StatefulSet actually scheduled and started all 3 replicas within the ResourceQuota you applied. Press `Ctrl+C` once all three show `1/1 Running`.

### Step 7 — Verify the cluster actually formed (not just 3 separate single-node brokers)

```bash
kubectl exec -n rabbitmq rabbitmq-0 -- rabbitmqctl cluster_status
```
*What it does:* asks node `rabbitmq-0` for the full cluster membership as it sees it.
*Why:* `Running` pods don't guarantee they've actually joined each other — this is the first real proof of clustering. Look for all three node names (`rabbit@rabbitmq-0...`, `rabbit@rabbitmq-1...`, `rabbit@rabbitmq-2...`) listed under both `Running Nodes` and `Disk Nodes`.

### Final resource allocation (recap)

| Resource | Per pod (limit) | × 3 pods | Ceiling | Headroom |
|---|---|---|---|---|
| Memory | 400Mi | 1200Mi | 3072Mi | 1872Mi (61%) |
| CPU | 400m | 1200m | 2000m | 800m (40%) |
| Disk (PVC) | 250Mi | 750Mi | 1024Mi | 274Mi (27%) |

---

## Validation Test

This validates two separate things: **(1)** the cluster is genuinely healthy and clustered, and **(2)** HA actually works — a message survives the sudden loss of the node holding it, with zero data loss.

### 1. Get the admin credentials

```bash
kubectl get secret --namespace rabbitmq rabbitmq -o jsonpath="{.data.rabbitmq-password}" | base64 -d; echo
```
*What it does:* decodes the auto-generated password the chart stored in the `rabbitmq` Secret.
*Why:* you need this to authenticate to the Management API in the next steps. (Username is `admin`, set in `values.yaml`.)

### 2. Port-forward the Management API

```bash
kubectl port-forward -n rabbitmq svc/rabbitmq 15672:15672 &
```
*What it does:* tunnels local port 15672 to the RabbitMQ Management HTTP API through the ClusterIP Service.
*Why:* lets you run `curl` from your own machine against the cluster without exposing it externally.

### 3. Confirm all 3 nodes are visible to the API

```bash
curl -s -u admin:<PASSWORD> http://127.0.0.1:15672/api/nodes | jq '.[].name'
```
*What it does:* lists every node the Management API sees as part of the cluster.
*Why:* a second, API-level confirmation (independent of `rabbitmqctl`) that clustering succeeded. Expect 3 node names.

### 4. Create a quorum queue and publish a test message

```bash
curl -s -u admin:<PASSWORD> -X PUT http://127.0.0.1:15672/api/queues/%2f/ha-test-queue \
  -H "content-type:application/json" \
  -d '{"durable":true,"arguments":{"x-queue-type":"quorum"}}'

# publish message 

curl -s -u admin:<PASSWORD> -X POST http://127.0.0.1:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type:application/json" \
  -d '{"properties":{},"routing_key":"ha-test-queue","payload":"hello-ha-rabbitmq","payload_encoding":"string"}'

# read message

curl -s -u 'admin:JVh6dxa59fWUnDoH' \
  -H 'content-type: application/json' \
  -X POST \
  http://127.0.0.1:15672/api/queues/%2f/ha-test-queue/get \
  -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto","truncate":50000}'

```
*What it does:* the first command explicitly creates a durable quorum queue (redundant with `default_queue_type = quorum`, but explicit here for clarity); the second publishes one message into it via the default exchange, routed by queue name.
*Why:* gives you a known message, in a known queue, whose survival you're about to test.

### 5. Identify which node holds the leader replica

```bash
kubectl exec -n rabbitmq rabbitmq-0 -- rabbitmq-queues quorum_status ha-test-queue

[root@localhost rabbitmq]# kubectl exec -n rabbitmq rabbitmq-0 -- rabbitmq-queues quorum_status ha-test-queue
Defaulted container "rabbitmq" out of: rabbitmq, prepare-plugins-dir (init)

Status of quorum queue ha-test-queue on node rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local ...
┌────────────────────────────────────────────────────────────────┬────────────┬────────────┬────────────────┬──────────────┬──────────────┬──────────────┬────────────────┬──────┬─────────────────┐
│ Node Name                                                      │ Raft State │ Membership │ Last Log Index │ Last Written │ Last Applied │ Commit Index │ Snapshot Index │ Term │ Machine Version │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local │ follower   │ voter      │ 5              │ 5            │ 5            │ 5            │ -1             │ 1    │ 7               │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-1.rabbitmq-headless.rabbitmq.svc.cluster.local │ follower   │ voter      │ 5              │ 5            │ 5            │ 5            │ -1             │ 1    │ 7               │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-2.rabbitmq-headless.rabbitmq.svc.cluster.local │ leader     │ voter      │ 5              │ 5            │ 5            │ 5            │ -1             │ 1    │ 7               │
└────────────────────────────────────────────────────────────────┴────────────┴────────────┴────────────────┴──────────────┴──────────────┴──────────────┴────────────────┴──────┴─────────────────┘

```
*What it does:* prints the Raft group for `ha-test-queue`, including which node is currently `Leader` and which are `Follower`.
*Why:* this is direct proof that leader election happened, and tells you exactly which pod to kill next to actually exercise failover (rather than deleting a follower, which wouldn't prove much).

### 6. Kill the leader pod to simulate a node failure

```bash
kubectl delete pod <leader-pod-name> -n rabbitmq --grace-period=0 --force

[root@localhost rabbitmq]# kubectl get pods -n rabbitmq
NAME         READY   STATUS    RESTARTS   AGE
rabbitmq-0   1/1     Running   0          13m
rabbitmq-1   1/1     Running   0          13m
rabbitmq-2   1/1     Running   0          13m
[root@localhost rabbitmq]#
[root@localhost rabbitmq]#
[root@localhost rabbitmq]# kubectl delete pod rabbitmq-2 -n rabbitmq --grace-period=0 --force
Warning: Immediate deletion does not wait for confirmation that the running resource has been terminated. The resource may continue to run on the cluster indefinitely.
pod "rabbitmq-2" force deleted from rabbitmq namespace
[root@localhost rabbitmq]# kubectl get pods -n rabbitmq
NAME         READY   STATUS     RESTARTS   AGE
rabbitmq-0   1/1     Running    0          14m
rabbitmq-1   1/1     Running    0          14m
rabbitmq-2   0/1     Init:0/1   0          5s
[root@localhost rabbitmq]#

```
*What it does:* immediately terminates the pod holding the leader replica, without waiting for a graceful shutdown — simulating an abrupt node/hardware failure rather than a clean restart.
*Why:* `--grace-period=0 --force` is what makes this a real failure test instead of a graceful handoff; you want to see the *unplanned*-failure recovery path.

### 7. Confirm the message survived and the queue is still usable

```bash
curl -s -u admin:<PASSWORD> -X POST http://127.0.0.1:15672/api/queues/%2f/ha-test-queue/get \
  -H "content-type:application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_false","encoding":"auto"}'


[root@localhost rabbitmq]# curl -s -u 'admin:JVh6dxa59fWUnDoH' \
  -H 'content-type: application/json' \
  http://127.0.0.1:15672/api/queues/%2f/ha-test-queue
Handling connection for 15672
{"consumer_details":[],"arguments":{"x-queue-type":"quorum"},"auto_delete":false,"consumer_capacity":0,"consumer_utilisation":0,"consumers":0,"deliveries":[],"delivery_limit":20,"durable":true,"effective_policy_definition":{},"exclusive":false,"garbage_collection":{"fullsweep_after":65535,"max_heap_size":0,"min_bin_vheap_size":2984878,"min_heap_size":233,"minor_gcs":62},"incoming":[],"leader":"rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local","members":["rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local","rabbit@rabbitmq-1.rabbitmq-headless.rabbitmq.svc.cluster.local","rabbit@rabbitmq-2.rabbitmq-headless.rabbitmq.svc.cluster.local"],"memory":34812,"message_bytes":0,"message_bytes_dlx":0,"message_bytes_persistent":0,"message_bytes_ram":0,"message_bytes_ready":0,"message_bytes_unacknowledged":0,"message_stats":{"ack":0,"ack_details":{"rate":0.0},"deliver":0,"deliver_details":{"rate":0.0},"deliver_get":0,"deliver_get_details":{"rate":0.0},"deliver_no_ack":0,"deliver_no_ack_details":{"rate":0.0},"get":0,"get_details":{"rate":0.0},"get_empty":4,"get_empty_details":{"rate":0.0},"get_no_ack":0,"get_no_ack_details":{"rate":0.0},"redeliver":0,"redeliver_details":{"rate":0.0}},"messages":0,"messages_details":{"rate":0.0},"messages_dlx":0,"messages_persistent":0,"messages_ram":0,"messages_ready":0,"messages_ready_details":{"rate":0.0},"messages_ready_high":0,"messages_ready_normal":0,"messages_ready_returned":0,"messages_unacknowledged":0,"messages_unacknowledged_details":{"rate":0.0},"name":"ha-test-queue","node":"rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local","online":["rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local","rabbit@rabbitmq-1.rabbitmq-headless.rabbitmq.svc.cluster.local","rabbit@rabbitmq-2.rabbitmq-headless.rabbitmq.svc.cluster.local"],"open_files":{"rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local":0,"rabbit@rabbitmq-1.rabbitmq-headless.rabbitmq.svc.cluster.local":0,"rabbit@rabbitmq-2.rabbitmq-headless.rabbitmq.svc.cluster.local":1},"operator_policy":null,"policy":null,"publishers":0,"reductions":70067,"reductions_details":{"rate":84.2},"single_active_consumer_tag":null,"state":"running","type":"quorum","vhost":"/"}[root@localhost rabbitmq]#
[root@localhost rabbitmq]#


[root@localhost rabbitmq]# kubectl exec -n rabbitmq rabbitmq-0 -- rabbitmq-queues quorum_status ha-test-queue                Defaulted container "rabbitmq" out of: rabbitmq, prepare-plugins-dir (init)
Status of quorum queue ha-test-queue on node rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local ...
┌────────────────────────────────────────────────────────────────┬────────────┬────────────┬────────────────┬──────────────┬──────────────┬──────────────┬────────────────┬──────┬─────────────────┐
│ Node Name                                                      │ Raft State │ Membership │ Last Log Index │ Last Written │ Last Applied │ Commit Index │ Snapshot Index │ Term │ Machine Version │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-0.rabbitmq-headless.rabbitmq.svc.cluster.local │ leader     │ voter      │ 8              │ 8            │ 8            │ 8            │ -1             │ 3    │ 7               │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-1.rabbitmq-headless.rabbitmq.svc.cluster.local │ follower   │ voter      │ 8              │ 8            │ 8            │ 8            │ -1             │ 3    │ 7               │
├────────────────────────────────────────────────────────────────┼────────────┼────────────┼────────────────┼──────────────┼──────────────┼──────────────┼────────────────┼──────┼─────────────────┤
│ rabbit@rabbitmq-2.rabbitmq-headless.rabbitmq.svc.cluster.local │ follower   │ voter      │ 8              │ 8            │ 8            │ 8            │ -1             │ 3    │ 7               │
└────────────────────────────────────────────────────────────────┴────────────┴────────────┴────────────────┴──────────────┴──────────────┴──────────────┴────────────────┴──────┴─────────────────┘

```
*What it does:* pulls one message back off `ha-test-queue` through the Management API (which is now being served by whichever node the API request happens to land on — proving the Service is routing correctly post-failover).
*Why:* if the JSON response shows `"payload":"hello-ha-rabbitmq"`, the message survived the forced deletion of its leader node — that's the actual HA guarantee, demonstrated end-to-end. You can re-run Step 5's `quorum_status` command against a surviving pod to see a new `Leader` has been elected among the remaining 2 nodes.

---

## Cleanup Steps

Run these in order to fully tear down the deployment and reclaim every byte of RAM, CPU, and disk it was using.

```bash
helm uninstall rabbitmq -n rabbitmq
```
*What it does:* removes the StatefulSet, both Services, Secret, ServiceAccount/RBAC, PodDisruptionBudget, and NetworkPolicy that Helm created.
*Why:* this is the primary teardown, but by design **Helm does not delete PVCs** created by a StatefulSet — that's a deliberate Kubernetes safety default to prevent accidental data loss, so it needs an explicit next step.

```bash
kubectl delete pvc -n rabbitmq -l app.kubernetes.io/instance=rabbitmq
```
*What it does:* deletes the 3 PersistentVolumeClaims (and, since they're backed by k3s's `local-path` provisioner, this also removes the underlying host-path directories on disk).
*Why:* this is what actually frees the ~750Mi of disk from Step 5 — without it, the data directories persist on the node indefinitely even though no pod is using them.

```bash
kubectl delete resourcequota rabbitmq-quota -n rabbitmq
```
*What it does:* removes the quota object applied in Step 3.
*Why:* namespace deletion below would remove this too, but it's good practice to tear down in reverse order of creation before the final namespace delete.

```bash
kubectl delete namespace rabbitmq
```
*What it does:* deletes the namespace itself and, as a final safety net, cascades deletion to anything left behind that the previous commands might have missed.
*Why:* guarantees a clean slate — confirm with `kubectl get all,pvc -n rabbitmq` afterward (it should error with "not found").

```bash
kill %1
```
*What it does:* stops the background `kubectl port-forward` process started during validation, if it's still running in your shell.
*Why:* otherwise it lingers as an orphaned local process even after the cluster it was tunneling into is gone.

---

## Appendix: Troubleshooting Quick Reference

| Symptom | Likely cause | Fix |
|---|---|---|
| `ImagePullBackOff` | Hitting the Aug 2025 Bitnami catalog restructuring — a pinned/versioned image tag that got moved to the unsupported `bitnamilegacy` registry | Run `kubectl describe pod <pod> -n rabbitmq` to see the exact image reference being pulled; if it's a specific version tag, either drop the pin to use the free `latest` tag or explicitly point `image.repository` at `bitnamilegacy/rabbitmq` |
| Pods stuck `Pending` | `ResourceQuota` or actual node capacity exhausted | `kubectl describe pod <pod> -n rabbitmq` — the Events section will name the exact quota or resource that was exceeded |
| Pods `CrashLoopBackOff` right after install | Erlang VM boot + peer discovery taking longer than probe `initialDelaySeconds` under CPU throttling | Increase `readinessProbe.initialDelaySeconds` / `livenessProbe.initialDelaySeconds` further in `values.yaml` and `helm upgrade` |
| Pod `OOMKilled` | 400Mi limit too tight for your actual message volume | Raise `resources.limits.memory` (and proportionally `memoryHighWatermark` stays relative, so no other change needed) — this is the first lever to pull, per the Resource Budget section above |
| `rabbitmqctl cluster_status` shows only 1 node per pod | Peer discovery RBAC or headless service DNS issue | Check `kubectl get svc -n rabbitmq` for `rabbitmq-headless`, and `kubectl logs rabbitmq-0 -n rabbitmq` for peer-discovery errors |
| StatefulSet seems to hang with 0 pods ever becoming Ready | `podManagementPolicy: OrderedReady` deadlock (pod 0 waiting to be Ready before pod 1 is even created, while pod 0 needs its peers to finish booting) | Confirm `podManagementPolicy: Parallel` is actually set in your applied values (`helm get values rabbitmq -n rabbitmq`) |
