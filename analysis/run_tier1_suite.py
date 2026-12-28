#!/usr/bin/env python3
"""
Automated multi-trial E2EE WebRTC SFU failover benchmark runner for `sfugue`.

Supports scaling from local KinD smoke tests (`--trials 3`) to Tier 2 cloud
benchmark campaigns (`--trials 30+`) while enforcing strict host RAM safety,
Zero-Trust secret scanning, and clean cluster resets between trials.

Conditions:
  - proactive-e2ee      : Calibrated death-signature watcher + 2-peer SFrame E2EE
  - proactive-plaintext : Calibrated watcher + 2-peer plaintext ablation (--no-e2ee)
  - udp-flood-edos      : Default watcher + 2-peer E2EE + 10s UDP flood burst
  - reactive-crash      : Watcher stopped + 2-peer E2EE + force-delete sfu-primary
"""

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT_DIR = REPO_ROOT / "results" / "multitrial"
DEFAULT_CONDITIONS = [
    "proactive-e2ee",
    "proactive-plaintext",
    "udp-flood-edos",
    "reactive-crash",
]
VALID_CONDITIONS = set(DEFAULT_CONDITIONS)

FORBIDDEN_PATTERN = re.compile(
    r"sframe|secret|privatekey|keymaterial|ratchet|salt|aes|plaintext|decryption",
    re.IGNORECASE,
)
MEM_SIZE_PATTERN = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(B|KiB|MiB|GiB|KB|MB|GB)", re.IGNORECASE)
SUPPRESSED_LOG_PATTERN = re.compile(
    r"udpDrops=([0-9]+(?:\.[0-9]+)?)/s,\s*dtlsRatio=([0-9]+(?:\.[0-9]+)?)"
)

PRIMARY_URL = "http://localhost:30000"
PRIMARY_LOCAL = "http://127.0.0.1:30000"
STANDBY_LOCAL = "http://127.0.0.1:30001"
PROM_URL = "http://127.0.0.1:30090"
KAFKA_EXTERNAL = "127.0.0.1:30094"

STANDBY_DTLS_KEY = 'sfugue_dtls_connected_transports{node_id="sfu-standby",role="standby"}'
STANDBY_AUDIO_SENT_KEY = 'sfugue_rtp_packets_sent_total{node_id="sfu-standby",role="standby",kind="audio"}'
STANDBY_VIDEO_SENT_KEY = 'sfugue_rtp_packets_sent_total{node_id="sfu-standby",role="standby",kind="video"}'
STANDBY_PREWARMED_KEY = 'sfugue_prewarmed_sessions{node_id="sfu-standby",role="standby"}'
PRIMARY_UDP_ERR_KEY = 'sfugue_udp_socket_receive_errors_total{node_id="sfu-primary",role="primary"}'


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_ms() -> int:
    return int(time.time() * 1000)


def run_cmd(cmd: list[str], timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def http_get_text(url: str, timeout: float = 5.0) -> str:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_prom_scalar(promql: str) -> float:
    url = f"{PROM_URL}/api/v1/query?query={urllib.parse.quote(promql)}"
    try:
        payload = json.loads(http_get_text(url, timeout=4.0))
        result = payload.get("data", {}).get("result", [])
        if not result:
            return 0.0
        val = float(result[0]["value"][1])
        return val if val == val else 0.0
    except Exception:
        return 0.0


def parse_sfugue_metrics(url: str) -> dict[str, float]:
    out: dict[str, float] = {}
    try:
        text = http_get_text(f"{url}/metrics", timeout=3.0)
        for line in text.splitlines():
            if line.startswith("sfugue_"):
                parts = line.rsplit(" ", 1)
                if len(parts) == 2:
                    try:
                        out[parts[0]] = float(parts[1])
                    except ValueError:
                        pass
    except Exception as exc:
        out["__error__"] = 1.0
        print(f"[warn] metrics scrape failed for {url}: {exc}", file=sys.stderr)
    return out


def sum_active_transports(metrics: dict[str, float]) -> float:
    return sum(v for k, v in metrics.items() if k.startswith("sfugue_active_transports{"))


def parse_mem_to_mib(mem_usage_str: str) -> float | None:
    """Parse first value from Docker `MemUsage` (e.g. `1.234GiB / 7.481GiB`) into MiB."""
    head = mem_usage_str.split("/", 1)[0].strip()
    match = MEM_SIZE_PATTERN.search(head)
    if not match:
        return None
    val = float(match.group(1))
    unit = match.group(2).lower()
    if unit == "gib":
        return round(val * 1024.0, 2)
    if unit == "gb":
        return round(val * 1000.0 / 1.048576, 2)
    if unit == "mib":
        return round(val, 2)
    if unit == "mb":
        return round(val * 1000.0 / 1024.0, 2)
    if unit == "kib":
        return round(val / 1024.0, 2)
    if unit == "kb":
        return round(val / 1048.576, 2)
    return round(val / (1024.0 * 1024.0), 4)


def read_free_mem_mb() -> dict[str, int]:
    proc = run_cmd(["free", "-m"], timeout=5)
    info: dict[str, int] = {}
    for line in proc.stdout.splitlines():
        if line.startswith("Mem:"):
            parts = line.split()
            info["totalMiB"] = int(parts[1])
            info["usedMiB"] = int(parts[2])
            info["freeMiB"] = int(parts[3])
            info["availableMiB"] = int(parts[6])
        elif line.startswith("Swap:"):
            parts = line.split()
            info["swapUsedMiB"] = int(parts[2])
            info["swapFreeMiB"] = int(parts[3])
    return info


def read_docker_stats() -> list[dict[str, Any]]:
    try:
        proc = run_cmd(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.PIDs}}",
            ],
            timeout=30,
        )
    except subprocess.TimeoutExpired:
        print("[warn] docker stats --no-stream timed out after 30s; skipping sample", file=sys.stderr)
        return []
    rows: list[dict[str, Any]] = []
    for line in proc.stdout.strip().splitlines():
        cols = line.split("\t")
        if len(cols) == 5:
            rows.append(
                {
                    "name": cols[0],
                    "cpuPerc": cols[1],
                    "memUsage": cols[2],
                    "memMiB": parse_mem_to_mib(cols[2]),
                    "memPerc": cols[3],
                    "pids": cols[4],
                }
            )
    return rows


def extract_kind_mem_mib(docker_rows: list[dict[str, Any]]) -> float | None:
    for row in docker_rows:
        if "sfu-testbed" in str(row.get("name", "")) and isinstance(row.get("memMiB"), (int, float)):
            return float(row["memMiB"])
    return None


def check_ram_guardrail(label: str, min_avail_mib: int) -> tuple[dict[str, int], list[dict[str, Any]]]:
    free_h = run_cmd(["free", "-h"], timeout=5)
    mem = read_free_mem_mb()
    docker_rows = read_docker_stats()
    kind_mib = extract_kind_mem_mib(docker_rows)
    print(
        f"[ram:{label}] avail={mem.get('availableMiB')} MiB used={mem.get('usedMiB')} MiB "
        f"swapUsed={mem.get('swapUsedMiB')} MiB kind={kind_mib} MiB"
    )
    if free_h.stdout.strip():
        print(free_h.stdout.strip())
    for row in docker_rows:
        print(f"  [docker] {row['name']} cpu={row['cpuPerc']} mem={row['memUsage']} pids={row['pids']}")
    avail = mem.get("availableMiB", 0)
    if avail < min_avail_mib:
        print(
            f"[ABORT] Host available RAM {avail} MiB dropped below safety floor {min_avail_mib} MiB!",
            file=sys.stderr,
        )
        sys.exit(2)
    return mem, docker_rows


def get_pod_logs(deploy: str, since_iso: str) -> list[str]:
    last_err: Exception | None = None
    for _ in range(3):
        try:
            proc = run_cmd(
                ["kubectl", "logs", f"deployment/{deploy}", f"--since-time={since_iso}"],
                timeout=60,
            )
            if proc.returncode == 0:
                return [line for line in proc.stdout.splitlines() if line.strip()]
            last_err = RuntimeError(proc.stderr.strip() or f"exit {proc.returncode}")
        except subprocess.TimeoutExpired as exc:
            last_err = exc
        time.sleep(2)
    raise RuntimeError(f"Failed to fetch logs for deployment/{deploy}: {last_err}")


def read_kafka_topic(
    topic: str,
    since_ms: int | None = None,
    expect_non_empty: bool = False,
) -> tuple[list[dict[str, Any]], int]:
    """Read JSON events from a Kafka topic with permanent --timeout-ms 10000 and retry."""
    attempts = 2 if expect_non_empty else 1
    events: list[dict[str, Any]] = []
    total = 0
    for attempt in range(attempts):
        proc = run_cmd(
            [
                "kubectl",
                "exec",
                "deploy/kafka",
                "--",
                "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server",
                "kafka:9092",
                "--topic",
                topic,
                "--from-beginning",
                "--timeout-ms",
                "10000",
            ],
            timeout=90,
        )
        events = []
        total = 0
        for line in proc.stdout.splitlines():
            stripped = line.strip()
            if not stripped.startswith("{"):
                continue
            total += 1
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            ts = obj.get("timestampMs") or obj.get("triggeredAtMs") or 0
            if since_ms is None or ts >= since_ms:
                events.append(obj)
        if events or not expect_non_empty:
            return events, total
        if attempt + 1 < attempts:
            print(f"[warn] Kafka read for {topic} returned 0 matching events; retrying once...", file=sys.stderr)
            time.sleep(2)
    return events, total


def scan_keys_and_strings(items: list[Any]) -> list[str]:
    matches: list[str] = []

    def walk(val: Any, path: str) -> None:
        if isinstance(val, dict):
            for k, v in val.items():
                fp = f"{path}.{k}" if path else k
                if FORBIDDEN_PATTERN.search(k):
                    matches.append(f"key:{fp}")
                walk(v, fp)
        elif isinstance(val, list):
            for idx, item in enumerate(val):
                walk(item, f"{path}[{idx}]")
        elif isinstance(val, str):
            if FORBIDDEN_PATTERN.search(val):
                matches.append(f"str:{path}={val[:120]}")

    for i, elem in enumerate(items):
        walk(elem, f"item[{i}]")
    return matches


def extract_json_object(text: str) -> dict[str, Any]:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise ValueError(f"Could not locate JSON payload in load-gen output:\n{text}")
    return json.loads(text[start : end + 1])


def ensure_no_stray_processes() -> list[str]:
    warnings: list[str] = []
    for pattern in ("chrome-headless-shell", "chromium", "telemetry-watcher/dist/index.js"):
        proc = run_cmd(["pgrep", "-f", pattern], timeout=5)
        pids = [p.strip() for p in proc.stdout.splitlines() if p.strip()]
        if pids:
            warnings.append(f"Terminated residual {pattern} PIDs: {pids}")
            for pid in pids:
                try:
                    os.kill(int(pid), signal.SIGTERM)
                except OSError:
                    pass
    if warnings:
        time.sleep(2)
        for pattern in ("chrome-headless-shell", "chromium", "telemetry-watcher/dist/index.js"):
            proc = run_cmd(["pgrep", "-f", pattern], timeout=5)
            for pid in proc.stdout.splitlines():
                pid = pid.strip()
                if pid:
                    try:
                        os.kill(int(pid), signal.SIGKILL)
                    except OSError:
                        pass
    return warnings


def wait_for_healthz(url: str, timeout_sec: float = 120.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_sec
    last_body: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            body = json.loads(http_get_text(f"{url}/healthz", timeout=3.0))
            last_body = body
            if body.get("mediasoupReady") is True and body.get("brokerHealthy") is True:
                return body
        except Exception:
            pass
        time.sleep(1.5)
    raise RuntimeError(f"Timed out waiting for healthy {url}/healthz; last={last_body}")


def ensure_cluster_healthy_between_trials(
    min_avail_mib: int,
    wait_udp_rate_cool: bool = False,
) -> tuple[list[str], dict[str, int], list[dict[str, Any]]]:
    warnings = ensure_no_stray_processes()
    wait_for_healthz(PRIMARY_LOCAL, timeout_sec=120.0)
    wait_for_healthz(STANDBY_LOCAL, timeout_sec=120.0)

    # Ensure zero stale active transports and zero pre-warmed transports on standby
    # so the next trial never collides with the 5-port UDP window (40006-40010).
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline:
        pm = parse_sfugue_metrics(PRIMARY_LOCAL)
        sm = parse_sfugue_metrics(STANDBY_LOCAL)
        p_active = sum_active_transports(pm)
        s_active = sum_active_transports(sm)
        s_prewarm = sm.get(STANDBY_PREWARMED_KEY, 0.0)
        if p_active == 0 and s_active == 0 and s_prewarm == 0:
            break
        time.sleep(2.0)
    else:
        warnings.append("Timed out waiting for active/prewarmed transports to drain to 0")

    if wait_udp_rate_cool:
        cool_deadline = time.monotonic() + 45.0
        while time.monotonic() < cool_deadline:
            udp_rate = parse_prom_scalar(
                'sum(rate(sfugue_udp_socket_receive_errors_total{node_id="sfu-primary"}[30s]))'
            )
            if udp_rate < 1.0:
                break
            time.sleep(3.0)

    mem, docker_rows = check_ram_guardrail("reset", min_avail_mib)
    # Give a 1s timestamp boundary so --since-time excludes prior trial logs cleanly.
    time.sleep(1.5)
    return warnings, mem, docker_rows


def parse_watcher_counters(lines: list[str]) -> dict[str, Any]:
    for line in reversed(lines):
        if "Summary counters:" in line:
            try:
                return json.loads(line.split("Summary counters:", 1)[1].strip())
            except json.JSONDecodeError:
                pass
    return {}


def parse_suppressed_flood_metrics(lines: list[str]) -> tuple[list[float], list[float]]:
    udp_drops: list[float] = []
    dtls_ratios: list[float] = []
    for line in lines:
        if "UNAUTHENTICATED_UDP_FLOOD" in line:
            match = SUPPRESSED_LOG_PATTERN.search(line)
            if match:
                udp_drops.append(float(match.group(1)))
                dtls_ratios.append(float(match.group(2)))
    return udp_drops, dtls_ratios


def start_watcher(env_overrides: dict[str, str]) -> tuple[subprocess.Popen[str], list[str], threading.Thread]:
    env = os.environ.copy()
    env.update(
        {
            "PROMETHEUS_URL": PROM_URL,
            "KAFKA_BROKERS": KAFKA_EXTERNAL,
            "STANDBY_SIGNALING_URL": STANDBY_LOCAL,
            "POLL_INTERVAL_MS": "3000",
        }
    )
    env.update(env_overrides)
    proc = subprocess.Popen(
        ["node", "telemetry-watcher/dist/index.js"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    lines: list[str] = []

    def reader() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            lines.append(line.rstrip("\n"))

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    return proc, lines, t


def stop_watcher(proc: subprocess.Popen[str], thread: threading.Thread) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    thread.join(timeout=5)


def run_loadgen(duration_sec: int, enable_e2ee: bool) -> tuple[dict[str, Any], int]:
    args = [
        "node",
        "load-gen/dist/index.js",
        "--sfu-url",
        PRIMARY_URL,
        "--headless",
        "--cpu-cores",
        "2,3",
        "--bots",
        "2",
        "--duration-sec",
        str(duration_sec),
        "--e2ee" if enable_e2ee else "--no-e2ee",
    ]
    proc = run_cmd(args, timeout=duration_sec + 90)
    if proc.returncode != 0:
        raise RuntimeError(
            f"load-gen exited {proc.returncode}:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return extract_json_object(proc.stdout), proc.returncode


def sample_metrics_and_ram(
    schedule_secs: list[int],
    stop_event: threading.Event,
    out_list: list[dict[str, Any]],
) -> None:
    origin = time.monotonic()
    for target in schedule_secs:
        wait_s = max(0.0, (origin + target) - time.monotonic())
        if stop_event.wait(wait_s):
            break
        try:
            pm = parse_sfugue_metrics(PRIMARY_LOCAL)
            sm = parse_sfugue_metrics(STANDBY_LOCAL)
            ram = read_free_mem_mb()
            docker_rows = read_docker_stats()
            out_list.append(
                {
                    "tPlusSec": target,
                    "timestamp": utc_now_iso(),
                    "hostRam": ram,
                    "kindRamMiB": extract_kind_mem_mib(docker_rows),
                    "sfuPrimaryMetrics": pm,
                    "sfuStandbyMetrics": sm,
                }
            )
        except Exception as exc:
            print(f"[warn] snapshot at t+{target}s failed: {exc}", file=sys.stderr)


def compute_resource_summary(
    ram_before: dict[str, int],
    ram_after: dict[str, int],
    docker_before: list[dict[str, Any]],
    docker_after: list[dict[str, Any]],
    snapshots: list[dict[str, Any]],
) -> dict[str, Any]:
    used_vals = [ram_before.get("usedMiB", 0), ram_after.get("usedMiB", 0)]
    avail_vals = [ram_before.get("availableMiB", 0), ram_after.get("availableMiB", 0)]
    kind_vals: list[float] = []
    for d in (docker_before, docker_after):
        k = extract_kind_mem_mib(d)
        if k is not None:
            kind_vals.append(k)
    for snap in snapshots:
        hr = snap.get("hostRam") or {}
        if "usedMiB" in hr:
            used_vals.append(int(hr["usedMiB"]))
        if "availableMiB" in hr:
            avail_vals.append(int(hr["availableMiB"]))
        km = snap.get("kindRamMiB")
        if isinstance(km, (int, float)):
            kind_vals.append(float(km))

    return {
        "ramBefore": ram_before,
        "ramAfter": ram_after,
        "dockerBefore": docker_before,
        "dockerAfter": docker_after,
        "peakHostUsedMiB": max(used_vals) if used_vals else 0,
        "minHostAvailableMiB": min(avail_vals) if avail_vals else 0,
        "peakKindRamMiB": round(max(kind_vals), 2) if kind_vals else None,
    }


def save_result(output_dir: Path, filename: str, payload: dict[str, Any]) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / filename
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"[saved] {path}")
    return path


def run_proactive_trial(
    condition: str,
    trial_num: int,
    enable_e2ee: bool,
    output_dir: Path,
    min_avail_mib: int,
) -> dict[str, Any]:
    trial_id = f"{condition}_trial-{trial_num:03d}"
    print(f"\n=== Running {trial_id} (e2ee={enable_e2ee}) ===")
    reset_warnings, ram_before, docker_before = ensure_cluster_healthy_between_trials(min_avail_mib)
    standby_before = parse_sfugue_metrics(STANDBY_LOCAL)
    base_audio_sent = standby_before.get(STANDBY_AUDIO_SENT_KEY, 0.0)
    base_video_sent = standby_before.get(STANDBY_VIDEO_SENT_KEY, 0.0)

    start_iso = utc_now_iso()
    start_ms = now_ms()
    watcher_env = {
        "POLL_INTERVAL_MS": "3000",
        "CONSECUTIVE_HITS_REQUIRED": "2",
        "FAILOVER_COOLDOWN_MS": "30000",
        "THRESHOLD_JITTER_MS": "0.01",
        "THRESHOLD_CPU_RATIO": "0.001",
        "MIN_VALID_DTLS_RATIO": "0.7",
        "MIN_ORGANIC_TRANSPORTS": "1",
    }
    w_proc, w_lines, w_thread = start_watcher(watcher_env)
    snapshots: list[dict[str, Any]] = []
    stop_evt = threading.Event()
    try:
        time.sleep(3)
        sampler = threading.Thread(
            target=sample_metrics_and_ram,
            args=([15, 22, 30, 38], stop_evt, snapshots),
            daemon=True,
        )
        sampler.start()
        try:
            loadgen, rc = run_loadgen(40, enable_e2ee=enable_e2ee)
        finally:
            stop_evt.set()
            sampler.join(timeout=10)
    finally:
        stop_watcher(w_proc, w_thread)

    time.sleep(2)
    ram_after, docker_after = check_ram_guardrail(f"{trial_id}:after", min_avail_mib)
    standby_logs = get_pod_logs("sfu-standby", start_iso)
    primary_logs = get_pod_logs("sfu-primary", start_iso)
    failover_events, total_failover_topic = read_kafka_topic(
        "sfugue.failover.trigger",
        since_ms=start_ms - 1000,
        expect_non_empty=True,
    )
    session_events, total_session_topic = read_kafka_topic(
        "sfugue.session.state",
        since_ms=start_ms - 1000,
        expect_non_empty=True,
    )

    secret_matches = (
        scan_keys_and_strings(failover_events)
        + scan_keys_and_strings(session_events)
        + scan_keys_and_strings(standby_logs)
        + scan_keys_and_strings(primary_logs)
    )
    claimed_lines = [line for line in standby_logs if "Claimed pre-warmed" in line]
    summaries = loadgen.get("summaries", [])
    decryption_errors = sum((s.get("sframe") or {}).get("decryptionErrors", -1) for s in summaries)
    all_switched = all(s.get("activeSignalingUrl") == STANDBY_LOCAL for s in summaries)
    all_handover_ttff = all(s.get("handoverTtffMs") is not None for s in summaries)
    if enable_e2ee:
        all_e2ee_state_ok = all(
            (s.get("sframe") or {}).get("enabled") is True and (s.get("ratchetEpoch") or 0) >= 2
            for s in summaries
        )
    else:
        all_e2ee_state_ok = all((s.get("sframe") or {}).get("enabled") is False for s in summaries)

    standby_max_dtls = max(
        (s["sfuStandbyMetrics"].get(STANDBY_DTLS_KEY, 0.0) for s in snapshots),
        default=0.0,
    )
    standby_audio_delta = max(
        (s["sfuStandbyMetrics"].get(STANDBY_AUDIO_SENT_KEY, base_audio_sent) - base_audio_sent for s in snapshots),
        default=0.0,
    )
    standby_video_delta = max(
        (s["sfuStandbyMetrics"].get(STANDBY_VIDEO_SENT_KEY, base_video_sent) - base_video_sent for s in snapshots),
        default=0.0,
    )
    watcher_counters = parse_watcher_counters(w_lines)

    passed = (
        rc == 0
        and len(summaries) == 2
        and decryption_errors == 0
        and all_switched
        and all_handover_ttff
        and all_e2ee_state_ok
        and len(claimed_lines) == 4
        and standby_max_dtls >= 4
        and standby_audio_delta > 0
        and standby_video_delta > 0
        and len(failover_events) >= 1
        and len(secret_matches) == 0
    )

    result = {
        "trialId": trial_id,
        "trialNumber": trial_num,
        "condition": condition,
        "enableE2ee": enable_e2ee,
        "startedAt": start_iso,
        "finishedAt": utc_now_iso(),
        "status": "PASS" if passed else "FAIL",
        "zeroTrustAudit": "ZERO_SECRET_MATCHES" if len(secret_matches) == 0 else "VIOLATION",
        "secretMatches": secret_matches,
        "watcherConfig": watcher_env,
        "watcherCounters": watcher_counters,
        "watcherLogs": w_lines,
        "assertions": {
            "botCount": len(summaries),
            "totalDecryptionErrors": decryption_errors,
            "allSwitchedToStandby": all_switched,
            "allHandoverTtffRecorded": all_handover_ttff,
            "e2eeModeStateValid": all_e2ee_state_ok,
            "standbyClaimedPrewarmedCount": len(claimed_lines),
            "standbyMaxDtlsConnected": standby_max_dtls,
            "standbyAudioPacketsSentDelta": standby_audio_delta,
            "standbyVideoPacketsSentDelta": standby_video_delta,
            "kafkaFailoverEventsInTest": len(failover_events),
            "kafkaFailoverTotalTopicMessages": total_failover_topic,
            "kafkaSessionStateEventsInTest": len(session_events),
            "kafkaSessionStateTotalTopicMessages": total_session_topic,
        },
        "loadGen": loadgen,
        "metricsSnapshots": snapshots,
        "kafkaFailoverEvents": failover_events,
        "kafkaSessionStateEvents": session_events,
        "standbyLogs": standby_logs,
        "primaryLogs": primary_logs,
        "resources": compute_resource_summary(ram_before, ram_after, docker_before, docker_after, snapshots),
        "cleanupWarnings": reset_warnings + ensure_no_stray_processes(),
    }
    save_result(output_dir, f"{trial_id}.json", result)
    return result


def run_udp_flood(target_ip: str, target_port: int, duration_sec: float, payload_size: int = 1200) -> dict[str, Any]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    payload = b"\x00" * payload_size
    packets = 0
    started = time.monotonic()
    deadline = started + duration_sec
    try:
        while time.monotonic() < deadline:
            sock.sendto(payload, (target_ip, target_port))
            packets += 1
    finally:
        sock.close()
    elapsed = time.monotonic() - started
    return {
        "target": f"{target_ip}:{target_port}",
        "payloadBytes": payload_size,
        "durationSec": round(elapsed, 3),
        "packetsSent": packets,
        "bytesSent": packets * payload_size,
        "pps": round(packets / elapsed, 1) if elapsed > 0 else 0.0,
    }


def run_udp_flood_trial(trial_num: int, output_dir: Path, min_avail_mib: int) -> dict[str, Any]:
    condition = "udp-flood-edos"
    trial_id = f"{condition}_trial-{trial_num:03d}"
    print(f"\n=== Running {trial_id} ===")
    reset_warnings, ram_before, docker_before = ensure_cluster_healthy_between_trials(
        min_avail_mib,
        wait_udp_rate_cool=True,
    )
    primary_before = parse_sfugue_metrics(PRIMARY_LOCAL)
    baseline_udp_errors = primary_before.get(PRIMARY_UDP_ERR_KEY, 0.0)

    start_iso = utc_now_iso()
    start_ms = now_ms()
    w_proc, w_lines, w_thread = start_watcher({"POLL_INTERVAL_MS": "3000"})
    flood_stats: dict[str, Any] = {}
    snapshots: list[dict[str, Any]] = []
    stop_evt = threading.Event()
    try:
        time.sleep(3)

        def flood_worker() -> None:
            time.sleep(12)
            flood_stats.update(run_udp_flood("127.0.0.1", 40000, 10.0, 1200))

        ft = threading.Thread(target=flood_worker, daemon=True)
        ft.start()
        sampler = threading.Thread(
            target=sample_metrics_and_ram,
            args=([10, 18, 25], stop_evt, snapshots),
            daemon=True,
        )
        sampler.start()
        try:
            loadgen, rc = run_loadgen(30, enable_e2ee=True)
        finally:
            ft.join(timeout=15)
            stop_evt.set()
            sampler.join(timeout=10)

        # Allow Prometheus 30s rate window to observe flood drops with dtlsRatio == 0.0
        for offset in (3, 8, 13):
            time.sleep(5 if offset > 3 else 3)
            docker_rows = read_docker_stats()
            snapshots.append(
                {
                    "tPlusPostSec": offset,
                    "timestamp": utc_now_iso(),
                    "hostRam": read_free_mem_mb(),
                    "kindRamMiB": extract_kind_mem_mib(docker_rows),
                    "sfuPrimaryMetrics": parse_sfugue_metrics(PRIMARY_LOCAL),
                    "sfuStandbyMetrics": parse_sfugue_metrics(STANDBY_LOCAL),
                }
            )
    finally:
        stop_watcher(w_proc, w_thread)

    ram_after, docker_after = check_ram_guardrail(f"{trial_id}:after", min_avail_mib)
    primary_after = parse_sfugue_metrics(PRIMARY_LOCAL)
    final_udp_errors = primary_after.get(PRIMARY_UDP_ERR_KEY, 0.0)
    udp_errors_delta = final_udp_errors - baseline_udp_errors

    failover_events, _ = read_kafka_topic("sfugue.failover.trigger", since_ms=start_ms - 1000)
    standby_logs = get_pod_logs("sfu-standby", start_iso)
    primary_logs = get_pod_logs("sfu-primary", start_iso)
    secret_matches = (
        scan_keys_and_strings(failover_events)
        + scan_keys_and_strings(standby_logs)
        + scan_keys_and_strings(primary_logs)
    )

    counters = parse_watcher_counters(w_lines)
    summaries = loadgen.get("summaries", [])
    decryption_errors = sum((s.get("sframe") or {}).get("decryptionErrors", -1) for s in summaries)
    flood_logs = [line for line in w_lines if "UNAUTHENTICATED_UDP_FLOOD" in line]
    observed_udp_drop_rates, observed_dtls_ratios = parse_suppressed_flood_metrics(w_lines)

    passed = (
        rc == 0
        and len(summaries) == 2
        and decryption_errors == 0
        and len(failover_events) == 0
        and counters.get("organicFailoversTriggered", -1) == 0
        and counters.get("udpFloodsSuppressed", 0) >= 1
        and udp_errors_delta > 0
        and len(secret_matches) == 0
    )

    result = {
        "trialId": trial_id,
        "trialNumber": trial_num,
        "condition": condition,
        "enableE2ee": True,
        "startedAt": start_iso,
        "finishedAt": utc_now_iso(),
        "status": "PASS" if passed else "FAIL",
        "zeroTrustAudit": "ZERO_SECRET_MATCHES" if len(secret_matches) == 0 else "VIOLATION",
        "secretMatches": secret_matches,
        "floodGenerator": flood_stats,
        "udpReceiveErrors": {
            "baseline": baseline_udp_errors,
            "postFlood": final_udp_errors,
            "delta": udp_errors_delta,
        },
        "observedUdpDropRatesPerSec": observed_udp_drop_rates,
        "observedSuppressedDtlsRatios": observed_dtls_ratios,
        "watcherCounters": counters,
        "watcherFloodLogs": flood_logs,
        "watcherLogs": w_lines,
        "assertions": {
            "botCount": len(summaries),
            "totalDecryptionErrors": decryption_errors,
            "kafkaFailoverEventsInTest": len(failover_events),
            "organicFailoversTriggered": counters.get("organicFailoversTriggered", -1),
            "udpFloodsSuppressed": counters.get("udpFloodsSuppressed", 0),
            "udpErrorsIncreased": udp_errors_delta > 0,
        },
        "loadGen": loadgen,
        "metricsSnapshots": snapshots,
        "primaryLogs": primary_logs,
        "standbyLogs": standby_logs,
        "resources": compute_resource_summary(ram_before, ram_after, docker_before, docker_after, snapshots),
        "cleanupWarnings": reset_warnings + ensure_no_stray_processes(),
    }
    save_result(output_dir, f"{trial_id}.json", result)
    return result


def get_primary_pod_name() -> str:
    proc = run_cmd(
        ["kubectl", "get", "pods", "-l", "app=sfu-primary", "-o", "jsonpath={.items[0].metadata.name}"],
        timeout=15,
    )
    return proc.stdout.strip()


def wait_for_primary_recovery(old_pod: str, deleted_monotonic: float) -> dict[str, Any]:
    new_pod = ""
    pod_ready_sec: float | None = None
    broker_healthy_sec: float | None = None
    health_payload: dict[str, Any] = {}
    deadline = deleted_monotonic + 150.0

    while time.monotonic() < deadline:
        if pod_ready_sec is None:
            proc = run_cmd(
                [
                    "kubectl",
                    "get",
                    "pods",
                    "-l",
                    "app=sfu-primary",
                    "-o",
                    "jsonpath={.items[0].metadata.name}|{.items[0].status.conditions[?(@.type=='Ready')].status}",
                ],
                timeout=15,
            )
            val = proc.stdout.strip()
            if "|" in val:
                name, ready = val.split("|", 1)
                if name and name != old_pod and ready == "True":
                    new_pod = name
                    pod_ready_sec = round(time.monotonic() - deleted_monotonic, 2)
        if broker_healthy_sec is None and pod_ready_sec is not None:
            try:
                body = json.loads(http_get_text(f"{PRIMARY_LOCAL}/healthz", timeout=2.5))
                health_payload = body
                if body.get("mediasoupReady") is True and body.get("brokerHealthy") is True:
                    broker_healthy_sec = round(time.monotonic() - deleted_monotonic, 2)
                    break
            except Exception:
                pass
        time.sleep(1.0)

    return {
        "oldPodName": old_pod,
        "newPodName": new_pod,
        "podReadySec": pod_ready_sec,
        "brokerHealthySec": broker_healthy_sec,
        "finalHealthz": health_payload,
    }


def run_reactive_crash_trial(trial_num: int, output_dir: Path, min_avail_mib: int) -> dict[str, Any]:
    condition = "reactive-crash"
    trial_id = f"{condition}_trial-{trial_num:03d}"
    print(f"\n=== Running {trial_id} ===")
    reset_warnings, ram_before, docker_before = ensure_cluster_healthy_between_trials(min_avail_mib)
    old_pod = get_primary_pod_name()

    start_iso = utc_now_iso()
    start_ms = now_ms()
    recovery_info: dict[str, Any] = {}
    kill_timestamp_iso = ""

    def killer() -> None:
        nonlocal kill_timestamp_iso
        time.sleep(16)
        kill_timestamp_iso = utc_now_iso()
        deleted_at = time.monotonic()
        print(f"[{trial_id}] Force-deleting sfu-primary pod {old_pod} at {kill_timestamp_iso}")
        run_cmd(
            ["kubectl", "delete", "pod", "-l", "app=sfu-primary", "--grace-period=0", "--force"],
            timeout=30,
        )
        recovery_info.update(wait_for_primary_recovery(old_pod, deleted_at))

    kt = threading.Thread(target=killer, daemon=True)
    kt.start()
    snapshots: list[dict[str, Any]] = []
    stop_evt = threading.Event()
    sampler = threading.Thread(
        target=sample_metrics_and_ram,
        args=([10, 22, 35], stop_evt, snapshots),
        daemon=True,
    )
    sampler.start()
    try:
        loadgen, rc = run_loadgen(40, enable_e2ee=True)
    finally:
        stop_evt.set()
        sampler.join(timeout=10)
        kt.join(timeout=160)

    ram_after, docker_after = check_ram_guardrail(f"{trial_id}:after", min_avail_mib)
    failover_events, _ = read_kafka_topic("sfugue.failover.trigger", since_ms=start_ms - 1000)
    session_events, _ = read_kafka_topic("sfugue.session.state", since_ms=start_ms - 1000)
    standby_logs = get_pod_logs("sfu-standby", start_iso)
    primary_logs = get_pod_logs("sfu-primary", start_iso)
    secret_matches = (
        scan_keys_and_strings(failover_events)
        + scan_keys_and_strings(session_events)
        + scan_keys_and_strings(standby_logs)
        + scan_keys_and_strings(primary_logs)
    )

    summaries = loadgen.get("summaries", [])
    decryption_errors = sum((s.get("sframe") or {}).get("decryptionErrors", -1) for s in summaries)
    frozen_media = all(
        (s.get("sframe") or {}).get("framesDecrypted", 0) < (s.get("sframe") or {}).get("framesEncrypted", 0)
        for s in summaries
    )
    frame_loss_summary = [
        {
            "botId": s.get("botId"),
            "framesEncrypted": (s.get("sframe") or {}).get("framesEncrypted", 0),
            "framesDecrypted": (s.get("sframe") or {}).get("framesDecrypted", 0),
            "lostOrFrozenFrames": (s.get("sframe") or {}).get("framesEncrypted", 0)
            - (s.get("sframe") or {}).get("framesDecrypted", 0),
            "lossPct": round(
                100.0
                * (
                    (s.get("sframe") or {}).get("framesEncrypted", 0)
                    - (s.get("sframe") or {}).get("framesDecrypted", 0)
                )
                / max(1, (s.get("sframe") or {}).get("framesEncrypted", 1)),
                2,
            ),
        }
        for s in summaries
    ]

    passed = (
        rc == 0
        and len(summaries) == 2
        and decryption_errors == 0
        and frozen_media
        and recovery_info.get("podReadySec") is not None
        and recovery_info.get("brokerHealthySec") is not None
        and len(failover_events) == 0
        and len(secret_matches) == 0
    )

    result = {
        "trialId": trial_id,
        "trialNumber": trial_num,
        "condition": condition,
        "enableE2ee": True,
        "startedAt": start_iso,
        "podKilledAt": kill_timestamp_iso,
        "finishedAt": utc_now_iso(),
        "status": "PASS" if passed else "FAIL",
        "zeroTrustAudit": "ZERO_SECRET_MATCHES" if len(secret_matches) == 0 else "VIOLATION",
        "secretMatches": secret_matches,
        "recovery": recovery_info,
        "frameLossSummary": frame_loss_summary,
        "assertions": {
            "botCount": len(summaries),
            "totalDecryptionErrors": decryption_errors,
            "mediaFrozenAfterCrash": frozen_media,
            "podRecovered": recovery_info.get("podReadySec") is not None,
            "brokerRecovered": recovery_info.get("brokerHealthySec") is not None,
            "kafkaFailoverEventsInTest": len(failover_events),
        },
        "loadGen": loadgen,
        "metricsSnapshots": snapshots,
        "primaryLogs": primary_logs,
        "standbyLogs": standby_logs,
        "resources": compute_resource_summary(ram_before, ram_after, docker_before, docker_after, snapshots),
        "cleanupWarnings": reset_warnings + ensure_no_stray_processes(),
    }
    save_result(output_dir, f"{trial_id}.json", result)
    return result


def parse_conditions(raw_items: list[str]) -> list[str]:
    parsed: list[str] = []
    for item in raw_items:
        for part in item.split(","):
            name = part.strip()
            if not name:
                continue
            if name not in VALID_CONDITIONS:
                raise SystemExit(
                    f"Unknown condition '{name}'. Valid choices: {', '.join(DEFAULT_CONDITIONS)}"
                )
            if name not in parsed:
                parsed.append(name)
    return parsed if parsed else list(DEFAULT_CONDITIONS)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run sequential multi-trial SFUGUE E2EE failover benchmarks."
    )
    parser.add_argument(
        "--trials",
        type=int,
        default=3,
        help="Number of trials per condition (default: 3; supports 30+ for cloud runs).",
    )
    parser.add_argument(
        "--start-trial",
        type=int,
        default=1,
        help="Starting trial index (default: 1).",
    )
    parser.add_argument(
        "--conditions",
        nargs="+",
        default=DEFAULT_CONDITIONS,
        help=f"Conditions to execute (comma or space separated). Default: {' '.join(DEFAULT_CONDITIONS)}",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Directory for per-trial raw JSON artifacts (default: results/multitrial).",
    )
    parser.add_argument(
        "--min-avail-ram-mib",
        type=int,
        default=500,
        help="Abort immediately if host available RAM drops below this threshold (default: 500 MiB).",
    )
    args = parser.parse_args()
    if args.trials < 1 or args.start_trial < 1:
        raise SystemExit("--trials and --start-trial must be >= 1")

    conditions = parse_conditions(args.conditions)
    print(
        f"[suite] Starting {args.trials} trial(s) x {len(conditions)} condition(s) "
        f"({', '.join(conditions)}) -> {args.output_dir}"
    )

    overall_peak_used = 0
    overall_min_avail = 10**9
    overall_peak_kind: float = 0.0
    failed_trials: list[str] = []

    for condition in conditions:
        for trial_num in range(args.start_trial, args.start_trial + args.trials):
            if condition == "proactive-e2ee":
                res = run_proactive_trial(condition, trial_num, True, args.output_dir, args.min_avail_ram_mib)
            elif condition == "proactive-plaintext":
                res = run_proactive_trial(condition, trial_num, False, args.output_dir, args.min_avail_ram_mib)
            elif condition == "udp-flood-edos":
                res = run_udp_flood_trial(trial_num, args.output_dir, args.min_avail_ram_mib)
            else:
                res = run_reactive_crash_trial(trial_num, args.output_dir, args.min_avail_ram_mib)

            r = res["resources"]
            overall_peak_used = max(overall_peak_used, r.get("peakHostUsedMiB", 0))
            overall_min_avail = min(overall_min_avail, r.get("minHostAvailableMiB", 10**9))
            if isinstance(r.get("peakKindRamMiB"), (int, float)):
                overall_peak_kind = max(overall_peak_kind, float(r["peakKindRamMiB"]))

            print(
                f"[result] {res['trialId']}: status={res['status']} "
                f"zeroTrust={res['zeroTrustAudit']} "
                f"decErr={res['assertions']['totalDecryptionErrors']} "
                f"peakUsedMiB={r.get('peakHostUsedMiB')} "
                f"minAvailMiB={r.get('minHostAvailableMiB')} "
                f"peakKindMiB={r.get('peakKindRamMiB')}"
            )
            if res["status"] != "PASS":
                failed_trials.append(res["trialId"])

    print(
        f"\n[suite] Finished {args.trials * len(conditions)} trial(s). "
        f"Failed={len(failed_trials)} {failed_trials if failed_trials else ''} | "
        f"PeakHostUsed={overall_peak_used} MiB | MinHostAvail={overall_min_avail} MiB | "
        f"PeakKindRAM={overall_peak_kind:.2f} MiB"
    )
    sys.exit(1 if failed_trials else 0)


if __name__ == "__main__":
    main()
