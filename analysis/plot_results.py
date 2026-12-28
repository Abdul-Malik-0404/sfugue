#!/usr/bin/env python3
"""
Compute per-condition descriptive statistics (mean, median, IQR, std dev, 95%
Student-t confidence intervals) and generate publication-grade 300 DPI plots
for the SFUGUE empirical benchmark suite.
"""

import os

os.environ.setdefault("MPLCONFIGDIR", "/tmp/sfugue-mpl")

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy import stats

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CSV = REPO_ROOT / "analysis" / "output" / "trials_summary.csv"
DEFAULT_TRIALS_DIR = REPO_ROOT / "results" / "multitrial"
DEFAULT_OUTPUT_DIR = REPO_ROOT / "analysis" / "output"

NUMERIC_METRICS = [
    "handover_ttff_ms",
    "ratchet_ms",
    "frame_loss_pct",
    "frames_encrypted",
    "frames_decrypted",
    "decryption_errors",
    "udp_floods_suppressed",
    "false_failovers",
    "peak_kind_ram_mib",
]

PALETTE = {
    "proactive-e2ee": "#1f6feb",
    "proactive-plaintext": "#2da44e",
    "reactive-crash": "#cf222e",
    "udp-flood-edos": "#bf8700",
}


def summarize_series(values: pd.Series) -> dict[str, float | int | None]:
    clean = values.dropna().astype(float).to_numpy()
    n = int(clean.size)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "median": None,
            "q25": None,
            "q75": None,
            "iqr": None,
            "std": None,
            "ci95_low": None,
            "ci95_high": None,
            "ci95_half_width": None,
        }
    mean = float(np.mean(clean))
    median = float(np.median(clean))
    q25 = float(np.percentile(clean, 25))
    q75 = float(np.percentile(clean, 75))
    iqr = q75 - q25
    if n >= 2:
        std = float(np.std(clean, ddof=1))
        se = std / np.sqrt(n)
        t_crit = float(stats.t.ppf(0.975, df=n - 1))
        hw = t_crit * se
    else:
        std = 0.0
        hw = 0.0
    return {
        "n": n,
        "mean": round(mean, 4),
        "median": round(median, 4),
        "q25": round(q25, 4),
        "q75": round(q75, 4),
        "iqr": round(iqr, 4),
        "std": round(std, 4),
        "ci95_low": round(mean - hw, 4),
        "ci95_high": round(mean + hw, 4),
        "ci95_half_width": round(hw, 4),
    }


def apply_pub_style() -> None:
    plt.rcParams.update(
        {
            "font.size": 10,
            "axes.titlesize": 12,
            "axes.titleweight": "bold",
            "axes.labelsize": 10.5,
            "axes.grid": True,
            "grid.alpha": 0.25,
            "grid.linestyle": "--",
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.facecolor": "white",
            "axes.facecolor": "white",
        }
    )


def plot_ttff_boxplot_ci(
    df: pd.DataFrame,
    stats_by_cond: dict[str, Any],
    ablation: dict[str, Any],
    out_path: Path,
) -> None:
    fig, ax = plt.subplots(figsize=(7.2, 4.8), dpi=300)
    order = ["proactive-plaintext", "proactive-e2ee"]
    labels = ["Proactive Plaintext\n(No SFrame)", "Proactive E2EE\n(SFrame AES-GCM-128)"]
    data = [
        df.loc[df["condition"] == cond, "handover_ttff_ms"].dropna().astype(float).to_numpy()
        for cond in order
    ]
    colors = [PALETTE[c] for c in order]

    bp = ax.boxplot(
        data,
        positions=[1, 2],
        widths=0.45,
        patch_artist=True,
        showfliers=False,
        medianprops={"color": "#111827", "linewidth": 2.0},
        whiskerprops={"linewidth": 1.2},
        capprops={"linewidth": 1.2},
    )
    for patch, color in zip(bp["boxes"], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.28)
        patch.set_edgecolor(color)
        patch.set_linewidth(1.5)

    rng = np.random.default_rng(42)
    for idx, (cond, vals, color) in enumerate(zip(order, data, colors), start=1):
        if vals.size > 0:
            jitter = rng.uniform(-0.08, 0.08, size=vals.size)
            ax.scatter(
                np.full(vals.size, idx) + jitter,
                vals,
                color=color,
                alpha=0.85,
                s=34,
                zorder=4,
                edgecolors="white",
                linewidths=0.5,
            )
        ms = stats_by_cond.get(cond, {}).get("handover_ttff_ms", {})
        if ms.get("mean") is not None:
            ax.errorbar(
                idx + 0.28,
                ms["mean"],
                yerr=ms["ci95_half_width"] or 0.0,
                fmt="D",
                color=color,
                markersize=6,
                capsize=5,
                linewidth=1.8,
                zorder=5,
                label=f"{cond}: μ={ms['mean']:.1f} ms (±{ms['ci95_half_width']:.1f})",
            )

    delta_ms = ablation.get("mean_delta_ms")
    ratchet_ms = stats_by_cond.get("proactive-e2ee", {}).get("ratchet_ms", {}).get("mean")
    if delta_ms is not None:
        r_txt = f" | Mean HKDF ratchet: {ratchet_ms:.2f} ms" if ratchet_ms is not None else ""
        p_txt = (
            f" | Welch p={ablation['welch_p_value']:.3f}"
            if ablation.get("welch_p_value") is not None
            else ""
        )
        ax.set_title(
            f"Proactive Handover TTFF: SFrame E2EE vs. Plaintext\n"
            f"Δ={delta_ms:+.1f} ms ({ablation.get('overhead_pct', 0.0):+.1f}%){r_txt}{p_txt}"
        )
    else:
        ax.set_title("Proactive Handover TTFF: SFrame E2EE vs. Plaintext")

    ax.set_xticks([1, 2])
    ax.set_xticklabels(labels)
    ax.set_ylabel("Handover Time-to-First-Frame (ms)")
    ax.set_xlim(0.5, 2.6)
    ax.set_ylim(bottom=0)
    ax.legend(loc="best", frameon=True, framealpha=0.92, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(out_path, dpi=300)
    plt.close(fig)


def plot_frame_loss_comparison(
    df: pd.DataFrame,
    stats_by_cond: dict[str, Any],
    out_path: Path,
) -> None:
    fig, ax = plt.subplots(figsize=(7.2, 4.8), dpi=300)
    order = ["proactive-e2ee", "reactive-crash"]
    labels = ["Proactive E2EE\nHandover", "Reactive Crash\nBaseline (Force-Kill)"]
    x = np.arange(len(order))
    width = 0.34

    loss_means, loss_cis, surv_means, surv_cis = [], [], [], []
    raw_loss: list[np.ndarray] = []
    raw_surv: list[np.ndarray] = []

    for cond in order:
        vals = df.loc[df["condition"] == cond, "frame_loss_pct"].dropna().astype(float).to_numpy()
        s_vals = 100.0 - vals
        raw_loss.append(vals)
        raw_surv.append(s_vals)
        lm = stats_by_cond.get(cond, {}).get("frame_loss_pct", {})
        mean_l = lm.get("mean") or 0.0
        hw_l = lm.get("ci95_half_width") or 0.0
        loss_means.append(mean_l)
        loss_cis.append(hw_l)
        surv_means.append(100.0 - mean_l)
        surv_cis.append(hw_l)

    bars_surv = ax.bar(
        x - width / 2,
        surv_means,
        width,
        yerr=surv_cis,
        capsize=5,
        color="#2da44e",
        alpha=0.82,
        edgecolor="#1a7f37",
        label="Frame Survival (%)",
    )
    bars_loss = ax.bar(
        x + width / 2,
        loss_means,
        width,
        yerr=loss_cis,
        capsize=5,
        color="#cf222e",
        alpha=0.82,
        edgecolor="#a40e26",
        label="Frame Loss / Frozen (%)",
    )

    rng = np.random.default_rng(7)
    for i in range(len(order)):
        if raw_surv[i].size > 0:
            ax.scatter(
                np.full(raw_surv[i].size, x[i] - width / 2) + rng.uniform(-0.06, 0.06, raw_surv[i].size),
                raw_surv[i],
                color="#0f5132",
                s=22,
                zorder=4,
            )
        if raw_loss[i].size > 0:
            ax.scatter(
                np.full(raw_loss[i].size, x[i] + width / 2) + rng.uniform(-0.06, 0.06, raw_loss[i].size),
                raw_loss[i],
                color="#67060c",
                s=22,
                zorder=4,
            )

    for bar, val in list(zip(bars_surv, surv_means)) + list(zip(bars_loss, loss_means)):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            min(104.5, val + 2.2),
            f"{val:.1f}%",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
        )

    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Percentage of Encrypted Frames (%)")
    ax.set_ylim(0, 114)
    ax.set_title("Frame Survival vs. Loss: Proactive E2EE Handover vs. Reactive Crash\n(Mean ± 95% Student-t CI with per-bot observations)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, 0.99), ncol=2, frameon=True, fontsize=9)
    fig.tight_layout()
    fig.savefig(out_path, dpi=300)
    plt.close(fig)


def plot_edos_suppression_summary(flood_trials: list[dict[str, Any]], out_path: Path) -> None:
    fig, ax1 = plt.subplots(figsize=(7.6, 4.8), dpi=300)
    if not flood_trials:
        ax1.text(0.5, 0.5, "No udp-flood-edos trial data found", ha="center", va="center")
        fig.savefig(out_path, dpi=300)
        plt.close(fig)
        return

    labels = [t["trialId"].replace("udp-flood-edos_", "") for t in flood_trials]
    kpps = [t["pps"] / 1000.0 for t in flood_trials]
    dtls_ratios = [t["meanSuppressedDtlsRatio"] for t in flood_trials]
    suppressed = [t["udpFloodsSuppressed"] for t in flood_trials]
    false_fo = [t["falseFailovers"] for t in flood_trials]
    x = np.arange(len(labels))

    bars = ax1.bar(
        x,
        kpps,
        width=0.45,
        color=PALETTE["udp-flood-edos"],
        alpha=0.80,
        edgecolor="#9a6700",
        label="UDP Flood Rate (kpps)",
    )
    for bar, k, sup, ff in zip(bars, kpps, suppressed, false_fo):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            k * 0.5,
            f"{k:.1f} kpps\n{sup} suppressed\n{ff} false FO",
            ha="center",
            va="center",
            fontsize=8.2,
            fontweight="bold",
            color="#1f2328",
        )

    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Injected UDP Flood Rate (kpps)", color="#7d4e00")
    ax1.set_ylim(0, max(kpps) * 1.35 if kpps else 100)
    ax1.tick_params(axis="y", labelcolor="#7d4e00")

    ax2 = ax1.twinx()
    ax2.spines["top"].set_visible(False)
    ax2.plot(
        x,
        dtls_ratios,
        color="#1f6feb",
        marker="o",
        markersize=7,
        linewidth=2.0,
        label="Observed DTLS Ratio (During Suppression)",
    )
    ax2.axhline(
        0.70,
        color="#cf222e",
        linestyle="--",
        linewidth=1.6,
        label="MIN_VALID_DTLS_RATIO Guard (0.70)",
    )
    ax2.set_ylabel("Authenticated DTLS Session Ratio", color="#1f6feb")
    ax2.set_ylim(-0.08, 1.05)
    ax2.tick_params(axis="y", labelcolor="#1f6feb")

    total_ff = sum(false_fo)
    ax1.set_title(
        f"Anti-EDoS UDP Flood Discrimination Summary\n"
        f"Total False Failovers: {total_ff} across {len(flood_trials)} trial(s)"
    )

    h1, l1 = ax1.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax1.legend(h1 + h2, l1 + l2, loc="upper center", bbox_to_anchor=(0.5, 0.99), ncol=2, frameon=True, fontsize=8.2)
    fig.tight_layout()
    fig.savefig(out_path, dpi=300)
    plt.close(fig)


def load_flood_trial_details(trials_dir: Path) -> list[dict[str, Any]]:
    details: list[dict[str, Any]] = []
    for path in sorted(trials_dir.glob("udp-flood-edos_*.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        flood = data.get("floodGenerator") or {}
        dtls_list = data.get("observedSuppressedDtlsRatios") or []
        counters = data.get("watcherCounters") or {}
        assertions = data.get("assertions") or {}
        details.append(
            {
                "trialId": data.get("trialId", path.stem),
                "pps": float(flood.get("pps", 0.0)),
                "packetsSent": int(flood.get("packetsSent", 0)),
                "bytesSent": int(flood.get("bytesSent", 0)),
                "udpErrorsDelta": float((data.get("udpReceiveErrors") or {}).get("delta", 0.0)),
                "observedSuppressedDtlsRatios": dtls_list,
                "meanSuppressedDtlsRatio": float(np.mean(dtls_list)) if dtls_list else 0.0,
                "udpFloodsSuppressed": int(
                    counters.get("udpFloodsSuppressed", assertions.get("udpFloodsSuppressed", 0))
                ),
                "falseFailovers": int(
                    counters.get(
                        "organicFailoversTriggered",
                        assertions.get("kafkaFailoverEventsInTest", 0),
                    )
                ),
            }
        )
    return details


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute SFUGUE stats and generate 300 DPI plots.")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--trials-dir", type=Path, default=DEFAULT_TRIALS_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args()

    if not args.csv.exists():
        print(f"[error] Missing CSV input: {args.csv}", file=sys.stderr)
        sys.exit(1)

    apply_pub_style()
    df = pd.read_csv(args.csv)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    stats_by_condition: dict[str, Any] = {}
    for cond in sorted(df["condition"].unique()):
        sub = df[df["condition"] == cond]
        stats_by_condition[cond] = {
            metric: summarize_series(sub[metric]) for metric in NUMERIC_METRICS if metric in sub.columns
        }

    # E2EE ablation comparison (proactive-e2ee vs proactive-plaintext)
    e2ee_ttff = df.loc[df["condition"] == "proactive-e2ee", "handover_ttff_ms"].dropna().astype(float).to_numpy()
    plain_ttff = df.loc[df["condition"] == "proactive-plaintext", "handover_ttff_ms"].dropna().astype(float).to_numpy()
    ablation: dict[str, Any] = {}
    if e2ee_ttff.size > 0 and plain_ttff.size > 0:
        delta = float(np.mean(e2ee_ttff) - np.mean(plain_ttff))
        ablation["mean_e2ee_ms"] = round(float(np.mean(e2ee_ttff)), 4)
        ablation["mean_plaintext_ms"] = round(float(np.mean(plain_ttff)), 4)
        ablation["mean_delta_ms"] = round(delta, 4)
        ablation["overhead_pct"] = (
            round(100.0 * delta / float(np.mean(plain_ttff)), 2) if np.mean(plain_ttff) > 0 else None
        )
        if e2ee_ttff.size >= 2 and plain_ttff.size >= 2:
            t_res = stats.ttest_ind(e2ee_ttff, plain_ttff, equal_var=False)
            u_res = stats.mannwhitneyu(e2ee_ttff, plain_ttff, alternative="two-sided")
            ablation["welch_t_stat"] = round(float(t_res.statistic), 4)
            ablation["welch_p_value"] = round(float(t_res.pvalue), 6)
            ablation["mannwhitney_u_stat"] = round(float(u_res.statistic), 4)
            ablation["mannwhitney_p_value"] = round(float(u_res.pvalue), 6)

    # Frame loss comparison (proactive-e2ee vs reactive-crash)
    pro_loss = stats_by_condition.get("proactive-e2ee", {}).get("frame_loss_pct", {}).get("mean")
    react_loss = stats_by_condition.get("reactive-crash", {}).get("frame_loss_pct", {}).get("mean")
    frame_loss_comp: dict[str, Any] = {}
    if pro_loss is not None and react_loss is not None:
        frame_loss_comp = {
            "proactive_e2ee_mean_loss_pct": pro_loss,
            "reactive_crash_mean_loss_pct": react_loss,
            "absolute_reduction_pct_pts": round(react_loss - pro_loss, 4),
        }

    flood_trials = load_flood_trial_details(args.trials_dir)
    summary_payload = {
        "inputCsv": str(args.csv.relative_to(REPO_ROOT)) if args.csv.is_relative_to(REPO_ROOT) else str(args.csv),
        "totalBotRows": int(len(df)),
        "zeroTrustAllClean": bool((df["zero_trust_status"] == "ZERO_SECRET_MATCHES").all()),
        "totalDecryptionErrors": int(df["decryption_errors"].sum()),
        "conditions": stats_by_condition,
        "comparisons": {
            "sframe_ablation_handover_ttff": ablation,
            "proactive_vs_reactive_frame_loss": frame_loss_comp,
        },
        "edosFloodTrials": flood_trials,
    }

    stats_path = args.output_dir / "stats_summary.json"
    stats_path.write_text(json.dumps(summary_payload, indent=2) + "\n", encoding="utf-8")

    ttff_plot = args.output_dir / "ttff_boxplot_ci.png"
    loss_plot = args.output_dir / "frame_loss_comparison.png"
    edos_plot = args.output_dir / "edos_suppression_summary.png"

    plot_ttff_boxplot_ci(df, stats_by_condition, ablation, ttff_plot)
    plot_frame_loss_comparison(df, stats_by_condition, loss_plot)
    plot_edos_suppression_summary(flood_trials, edos_plot)

    print(f"[plot] Wrote {stats_path}")
    print(f"[plot] Wrote {ttff_plot}")
    print(f"[plot] Wrote {loss_plot}")
    print(f"[plot] Wrote {edos_plot}")


if __name__ == "__main__":
    main()
