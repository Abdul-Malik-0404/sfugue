# Chaos Mesh Experiments (`FR-M6`) — Tier 2 Cloud Runbook

Declarative Chaos Mesh `v1alpha1` experiments targeting `sfu-primary` for reproducible WebRTC SFU failover benchmarking.

> [!IMPORTANT]
> **Tier 1 (Local 8 GB KinD) vs. Tier 2 (Cloud k3s / Multi-VM VPC):**
> Do **not** install Chaos Mesh controller/daemon pods into the local 8 GB Arch Linux KinD cluster (`sfu-testbed`). Doing so consumes unnecessary control-plane/DaemonSet RAM and pushes the local cluster past its `< 1.5 GiB` budget. On Tier 1, `analysis/run_tier1_suite.py` exercises equivalent paths using calibrated watcher thresholds and `kubectl delete pod --grace-period=0 --force`. These CRDs are authored specifically for **Tier 2** multi-VM cloud clusters.

---

## 1. Exact Target Selectors (Aligned 1-to-1 with `infra/k8s/sfu-deployment.yaml`)

| Field | Value |
| :--- | :--- |
| Namespace | `default` |
| `labelSelectors.app` | `sfu-primary` |
| `labelSelectors.sfu-role` | `primary` |
| `labelSelectors["app.kubernetes.io/part-of"]` | `sfugue` |

- `sfu-primary` uses `strategy: type: Recreate` so killed pods release host UDP ports `40000–40005` before the replacement pod starts.
- `sfu-standby` holds disjoint UDP ports `40006–40010` and is **never** targeted by these experiments.

---

## 2. Installing Chaos Mesh on Tier 2 Cloud Clusters (Helm)

Add the Chaos Mesh Helm repository:

```bash
helm repo add chaos-mesh https://charts.chaos-mesh.org
helm repo update
kubectl create namespace chaos-mesh
```

### Option A — k3s Cluster
k3s uses a non-default containerd socket path:

```bash
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock
```

### Option B — Standard containerd Cluster (kubeadm / managed VPC Kubernetes)

```bash
helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock
```

Verify controller and DaemonSet readiness:

```bash
kubectl get pods -n chaos-mesh
kubectl api-resources | grep chaos-mesh.org
```

---

## 3. Applying, Inspecting & Cleaning Up Experiments

### UC-03 Reactive Crash Baseline (`pod-kill-experiment.yaml`)
Terminates one `sfu-primary` pod (`gracePeriod: 0`) to measure reactive recovery time and SFrame frame freeze/loss:

```bash
kubectl apply -f infra/chaos/pod-kill-experiment.yaml
kubectl get podchaos -n default
kubectl describe podchaos sfugue-primary-pod-kill -n default
kubectl delete -f infra/chaos/pod-kill-experiment.yaml
```

### UC-01 Proactive WAN Degradation (`network-delay-experiment.yaml`)
Injects `60ms` latency with `45ms` jitter (`correlation: "25"`, `direction: both`, `duration: "45s"`) onto `sfu-primary`:

```bash
kubectl apply -f infra/chaos/network-delay-experiment.yaml
kubectl get networkchaos -n default
kubectl describe networkchaos sfugue-primary-network-delay -n default
kubectl delete -f infra/chaos/network-delay-experiment.yaml
```

### Companion Packet-Loss Profile (`5%` loss)
`infra/chaos/network-delay-experiment.yaml` includes a commented `action: loss` profile (`loss: "5"`, `correlation: "25"`). Extract it into a standalone manifest (or switch `action: netem` to combine delay and loss). **Do not** apply two separate `NetworkChaos` objects to `sfu-primary` at the same time — Chaos Mesh `tc netem` qdiscs conflict on the same network interface.

---

## 4. Pairing with `analysis/run_tier1_suite.py` on Tier 2 (`--trials 30`)

On Tier 2 cloud clusters, keep `telemetry-watcher` at its **default production thresholds** (no lowered smoke calibration overrides):

| Env Var | Default | Role in Death Signature |
| :--- | :---: | :--- |
| `THRESHOLD_JITTER_MS` | `40` | Exceeded by `jitter: "45ms"` in `network-delay-experiment.yaml` |
| `THRESHOLD_PLI_RATE` | `5` | Captures RTCP PLI recovery storms (`req/s`) |
| `THRESHOLD_NACK_RATE` | `20` | Captures RTCP NACK retransmission storms (`req/s`) |
| `THRESHOLD_CPU_RATIO` | `0.85` | Tracks worker saturation under concurrent bots |
| `THRESHOLD_UDP_DROP_RATE` | `10` | Tracks kernel UDP receive errors (`err/s`) |
| `MIN_VALID_DTLS_RATIO` | `0.7` | Anti-EDoS guard separating organic calls from UDP floods |

Typical Tier 2 campaign workflow:
1. Run `telemetry-watcher` with default thresholds pointing at Prometheus and Kafka KRaft.
2. Execute `analysis/run_tier1_suite.py --trials 30 --conditions proactive-e2ee proactive-plaintext udp-flood-edos reactive-crash` (substituting `sfugue-primary-network-delay` for lowered jitter thresholds in `proactive-*` trials and `sfugue-primary-pod-kill` for `kubectl delete pod --grace-period=0 --force` in `reactive-crash` trials).
3. Export and plot the 30-trial dataset with:

```bash
python3 analysis/export_metrics.py --input-dir results/multitrial --output-csv analysis/output/trials_summary.csv
python3 analysis/plot_results.py --csv analysis/output/trials_summary.csv --trials-dir results/multitrial --output-dir analysis/output
```

---

## 5. Private-VPC-Only Safety Boundary (Volumetric UDP Flood Tests)

> [!CAUTION]
> **STRICT CONTAINMENT REQUIRED FOR `udp-flood-edos`:**
> - Run synthetic UDP flood generators **exclusively inside an isolated RFC 1918 private VPC subnet** (e.g., `10.0.0.0/16` or `172.16.0.0/12`) between the dedicated load-gen VM and the `sfu-primary` node.
> - Restrict firewall / security-group ingress rules so UDP ports `40000–40010` accept flood traffic **only** from the internal load-gen host IP — never expose UDP flood targets or scripts to the public internet, shared campus VLANs, or third-party endpoints.
> - Never run volumetric UDP floods against cloud provider load balancers or NAT gateways (risk of provider AUP suspension and egress billing spikes); route directly over private VPC IPs.
