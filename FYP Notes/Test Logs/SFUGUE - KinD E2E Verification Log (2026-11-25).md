---
title: SFUGUE - KinD E2E Functional Verification (Tests 1–4)
date: 2026-11-25
project: "[[SFUGUE]]"
tags:
  - fyp
  - sfugue
  - webrtc
  - mediasoup
  - chaos-engineering
  - ipd-verification
status: partial-pass
---

# SFUGUE — End-to-End KinD Verification Log (2026-11-25)

## Environment & Resource Envelope
- **Host:** Arch Linux, 11th Gen Intel Core i3, 8 GB RAM (`2.4 GiB` available post-run)
- **Cluster:** Single-node [[KinD]] (`sfu-testbed`, `kindest/node:v1.37.0`) — `1.09–1.34 GiB` total container footprint
- **Pods:** `sfu-primary` (UDP `40000–40005`), `sfu-standby` (UDP `40006–40010`), `kafka` ([[Kafka KRaft]]), `prometheus` (5s scrape, `health: up`)
- **Stack:** `node:22-bookworm-slim`, `mediasoup@3.30.1`, `kafkajs`, Playwright headless Chromium pinned to CPU cores `2,3`
- **Deployment Strategy:** `Recreate` on SFU pods to prevent `hostPort` UDP binding deadlocks

---

## Functional Verification Summary

| Test | Scenario / RQ | Outcome | Key Observed Metrics |
| :--- | :--- | :--- | :--- |
| **Test 1** | Live Standby State Replication (Steady-State [[SFrame]] E2EE) | **PASS** | 25s 2-peer session: `bot-1` TTFF `7766.5 ms` (`1863` enc / `1755` dec), `bot-2` TTFF `7721.8 ms` (`1859` enc / `1796` dec), `0` decryption errors. `12` Kafka events synced (`ROOM_CREATED`, `TRANSPORT_SYNC`, `PRODUCER_SYNC`, `PEER_DISCONNECTED`). `sfu-standby` pre-warmed `4` transports (`40006–40010`) + `4` audio/video SSRCs. Payload audit: `ZERO_SECRET_MATCHES`. |
| **Test 2** | Proactive Telemetry-Triggered Failover (`UC-01` / `RQ4`) | **PARTIAL** *(Control plane PASS; client switch pending)* | Calibrated [[telemetry-watcher]] (`THRESHOLD_JITTER_MS=0.01`, `THRESHOLD_CPU_RATIO=0.001`, `CONSECUTIVE_HITS_REQUIRED=2`, `MIN_VALID_DTLS_RATIO=0.7`) detected organic [[Death Signature]] (`jitter=2.0 ms`, `cpuRatio=0.02`, `validDtlsSessionRatio=1.0`), published `PROACTIVE_EVACUATION` to `sfugue.failover.trigger`, and suppressed `8` polls under `30s` cooldown. `sfu-standby` promoted `4` pre-warmed transports; both bots received `failoverEventsReceived: 2` (`0` decryption errors) but stayed on `:30000`. |
| **Test 3** | Unauthenticated UDP Flood Suppression / [[Anti-EDoS]] (`UC-02` / `RQ2`) | **PASS** | 10s volumetric burst of `1,052,215` × `1200 B` UDP packets (`1.26 GB`, `105,221.5 pps`) hit `127.0.0.1:40000`. Kernel `/proc/net/snmp` `InErrors`/`RcvbufErrors` jumped `0 → 62,077` (`sfugue_udp_socket_receive_errors_total=124154`). Active E2EE peers had `0` RTP loss & `0` decryption errors. Watcher logged `UNAUTHENTICATED_UDP_FLOOD` (`udpDrops=298.2/s`, `dtlsRatio=0.00`) and emitted `0` failover triggers. |
| **Test 4** | Ungraceful Crash Recovery Baseline (`UC-03` / `RQ3`) | **PASS** | `sfu-primary` force-deleted (`--grace-period=0 --force`) 10s into a 40s E2EE call. K8s `Recreate` respawned replacement pod in `8.80 s`; Kafka consumer-group rebalance restored `brokerHealthy: true` in `46.23 s`. Both bots kept encrypting (`2813` frames) while remote decryption froze permanently at `1055` frames (`~1758` frames / `62%` of call lost). |

---

## Infrastructure Bugs Fixed Before Running Tests
1. **Node 22 Upgrade (`sfu-node/Dockerfile`):** `mediasoup@3.30.1` requires Node `>= 22` (`node:22-bookworm-slim`).
2. **KRaft Advertised Listeners (`infra/k8s/kafka.yaml`):** Fixed `0.0.0.0` meta-address `CrashLoopBackOff` by advertising `PLAINTEXT://kafka:9092` and `EXTERNAL://127.0.0.1:30094`.
3. **HostPort Deadlock (`infra/k8s/sfu-deployment.yaml`):** Set `strategy: type: Recreate` so restarted pods release UDP ports before respawning.
4. **Resilient Broker Boot (`sfu-node/src/server.ts`):** Added background Kafka connect/subscribe retries so `/healthz` stays responsive while KRaft boots.

---

## Immediate Next Sprint (Post-Training Antigravity Pass)
- [ ] **Stable `peerId` Keying (`socketHandler.ts` & `mediaManager.ts`):** Index `TRANSPORT_SYNC` / `prewarmedSessions` by `?peerId=bot-1` instead of ephemeral `socket.id` so reconnecting peers claim promoted standby transports.
- [ ] **Client-Side Handover & SFrame Ratchet (`sfu-node/index.html` & `load-gen/src/botRunner.ts`):** Wire `proactiveFailover` to reconnect Socket.IO to `sfu-standby`, call `ratchetKey()` (`epoch >= 2`), close old primary transports, and log `handoverTtffMs` + `lastRatchetDurationMs`.
- [ ] **Local `mediasoup-client` Serving (`sfu-node/`):** Serve `mediasoup-client` locally instead of `https://esm.sh` to eliminate intermittent `15s` cold-start timeouts during headless Playwright runs.
- [ ] **Re-run Test 2:** Capture live proactive `handoverTtffMs` vs. Test 4's reactive crash blackout, then update [[SFUGUE]] Appendix M & SRS Doc.