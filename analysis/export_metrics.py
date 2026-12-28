#!/usr/bin/env python3
"""
Export raw multi-trial JSON logs from `results/multitrial/` into a flat CSV
table (`analysis/output/trials_summary.csv`) for statistical evaluation.
"""

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT_DIR = REPO_ROOT / "results" / "multitrial"
DEFAULT_OUTPUT_CSV = REPO_ROOT / "analysis" / "output" / "trials_summary.csv"

CSV_COLUMNS = [
    "trial_id",
    "condition",
    "bot_id",
    "handover_ttff_ms",
    "ratchet_ms",
    "decryption_errors",
    "frames_encrypted",
    "frames_decrypted",
    "frame_loss_pct",
    "udp_floods_suppressed",
    "false_failovers",
    "zero_trust_status",
    "peak_kind_ram_mib",
]


def format_float(value: float | int | None, digits: int = 4) -> str:
    if value is None:
        return ""
    return f"{float(value):.{digits}f}"


def extract_rows(trial_data: dict[str, Any]) -> list[dict[str, Any]]:
    trial_id = str(trial_data.get("trialId") or "")
    condition = str(trial_data.get("condition") or "")
    zero_trust = str(trial_data.get("zeroTrustAudit") or "UNKNOWN")
    peak_kind_ram = (trial_data.get("resources") or {}).get("peakKindRamMiB")
    watcher_counters = trial_data.get("watcherCounters") or {}
    assertions = trial_data.get("assertions") or {}

    udp_suppressed = 0
    false_failovers = 0
    if condition == "udp-flood-edos":
        udp_suppressed = int(
            watcher_counters.get("udpFloodsSuppressed", assertions.get("udpFloodsSuppressed", 0))
        )
        false_failovers = int(
            watcher_counters.get(
                "organicFailoversTriggered",
                assertions.get("kafkaFailoverEventsInTest", 0),
            )
        )

    rows: list[dict[str, Any]] = []
    summaries = (trial_data.get("loadGen") or {}).get("summaries") or []
    for bot in summaries:
        sframe = bot.get("sframe") or {}
        sframe_enabled = bool(sframe.get("enabled", False))
        frames_enc = int(sframe.get("framesEncrypted", 0))
        frames_dec = int(sframe.get("framesDecrypted", 0))
        dec_err = int(sframe.get("decryptionErrors", 0))

        frame_loss_pct: float | None = None
        if sframe_enabled and frames_enc > 0:
            frame_loss_pct = 100.0 * (frames_enc - frames_dec) / frames_enc

        handover_ttff = bot.get("handoverTtffMs")
        ratchet_ms = bot.get("lastRatchetDurationMs") if sframe_enabled else None

        rows.append(
            {
                "trial_id": trial_id,
                "condition": condition,
                "bot_id": str(bot.get("botId") or ""),
                "handover_ttff_ms": format_float(handover_ttff, 3),
                "ratchet_ms": format_float(ratchet_ms, 4),
                "decryption_errors": dec_err,
                "frames_encrypted": frames_enc,
                "frames_decrypted": frames_dec,
                "frame_loss_pct": format_float(frame_loss_pct, 4),
                "udp_floods_suppressed": udp_suppressed,
                "false_failovers": false_failovers,
                "zero_trust_status": zero_trust,
                "peak_kind_ram_mib": format_float(peak_kind_ram, 2),
            }
        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Export multi-trial SFUGUE JSONs to CSV.")
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT_DIR)
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_OUTPUT_CSV)
    args = parser.parse_args()

    json_files = sorted(args.input_dir.glob("*.json"))
    if not json_files:
        print(f"[error] No JSON trial files found in {args.input_dir}", file=sys.stderr)
        sys.exit(1)

    all_rows: list[dict[str, Any]] = []
    violations: list[str] = []
    conditions: set[str] = set()
    total_dec_errors = 0

    for path in json_files:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("zeroTrustAudit") != "ZERO_SECRET_MATCHES":
            violations.append(path.name)
        conditions.add(str(data.get("condition", "")))
        rows = extract_rows(data)
        total_dec_errors += sum(int(r["decryption_errors"]) for r in rows)
        all_rows.extend(rows)

    args.output_csv.parent.mkdir(parents=True, exist_ok=True)
    with args.output_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(all_rows)

    print(
        f"[export] Wrote {len(all_rows)} rows from {len(json_files)} trial JSON(s) "
        f"({', '.join(sorted(conditions))}) -> {args.output_csv}"
    )
    print(
        f"[export] total_decryption_errors={total_dec_errors} | "
        f"zero_trust_violations={len(violations)}"
    )
    if violations:
        print(f"[error] Zero-Trust violations detected in: {violations}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
