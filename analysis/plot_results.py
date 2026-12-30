#!/usr/bin/env python3
"""
Compute trial-level (anti-pseudoreplication) and bot-level descriptive
statistics and generate publication-grade 300 DPI plots for the SFUGUE
empirical benchmark suite.

CI methodology:
- Bounded percentage metrics (`frame_loss_pct`, `frame_survival_pct`):
  Non-parametric percentile bootstrap 95% CIs (10,000 resamples, seed 42),
  clamped strictly to [0.0, 100.0].
- Latency & non-negative metrics (`handover_ttff_ms`, `ratchet_ms`, counts,
  RAM): Student-t 95% CIs clamped at lower bound 0.0.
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

BOOTSTRAP_RESAMPLES = 10_000
BOOTSTRAP_SEED = 42

PERCENTAGE_METRICS = {"frame_loss_pct", "frame_survival_pct"}

NUMERIC_METRICS = [
    "handover_ttff_ms",
    "ratchet_ms",
    "frame_loss_pct",
    "frame_survival_pct",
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


def compute_bootstrap_ci(
    clean: np.ndarray,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    lower_bound: float = 0.0,
    upper_bound: float = 100.0,
) -> tuple[float, float]:
    if clean.size <= 1:
        val = float(np.clip(np.mean(clean), lower_bound, upper_bound))
        return val, val
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, clean.size, size=(resamples, clean.size))
    boot_means = np.mean(clean[idx], axis=1)
    lo, hi = np.percentile(boot_means, [2.5, 97.5])
    return float(np.clip(lo, lower_bound, upper_bound)), float(
        np.clip(hi, lower_bound, upper_bound)
    )


def summarize_series(values: pd.Series, metric_name: str) -> dict[str, float | int | str | None]:
    clean = values.dropna().astype(float).to_numpy()
    n = int(clean.size)
    is_pct = metric_name in PERCENTAGE_METRICS
    ci_method = "percentile_bootstrap_10000" if is_pct else "student_t_clamped_zero"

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
            "ci_method": ci_method,
        }

    mean = float(np.mean(clean))
    median = float(np.median(clean))
    q25 = float(np.percentile(clean, 25))
    q75 = float(np.percentile(clean, 75))
    iqr = q75 - q25
    std = float(np.std(clean, ddof=1)) if n >= 2 else 0.0

    if is_pct:
        ci_low, ci_high = compute_bootstrap_ci(
            clean,
            resamples=BOOTSTRAP_RESAMPLES,
            seed=BOOTSTRAP_SEED,
            lower_bound=0.0,
            upper_bound=100.0,
        )
        hw = (ci_high - ci_low) / 2.0
    else:
        if n >= 2:
            se = std / np.sqrt(n)
            t_crit = float(stats.t.ppf(0.975, df=n - 1))
            raw_hw = t_crit * se
        else:
            raw_hw = 0.0
        ci_low = max(0.0, mean - raw_hw)
        ci_high = max(ci_low, mean + raw_hw)
        hw = (ci_high - ci_low) / 2.0

    return {
        "n": n,
        "mean": round(mean, 4),
        "median": round(median, 4),
        "q25": round(q25, 4),
        "q75": round(q75, 4),
        "iqr": round(iqr, 4),
        "std": round(std, 4),
        "ci95_low": round(ci_low, 4),
        "ci95_high": round(ci_high, 4),
        "ci95_half_width": round(hw, 4),
        "ci_method": ci_method,
    }


def summarize_dataframe(df: pd.DataFrame) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for cond in sorted(df["condition"].unique()):
        sub = df[df["condition"] == cond]
        out[cond] = {
            metric: summarize_series(sub[metric], metric)
            for metric in NUMERIC_METRICS
            if metric in sub.columns
        }
    return out


def apply_pub_style() -> None:
    plt.rcParams.update(
        {
            "font.size": 10,
            "axes.titlesize": 11.2,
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


def sample_subtitle(n_trials: int, n_bots: int) -> str:
    return f"n = {n_trials} trials ({n_bots} bots) — Tier 1 Smoke"


def plot_ttff_boxplot_ci(
    df_trials: pd.DataFrame,
    df_bots: pd.DataFrame,
    trial_stats: dict[str, Any],
    ablation: dict[str, Any],
    out_path: Path,
) -> None:
    fig, ax = plt.subplots(figsize=(7.6, 5.1), dpi=300)
    order = ["proactive-plaintext", "proactive-e2ee"]
    labels = ["Proactive Plaintext\n(No SFrame)", "Proactive E2EE\n(SFrame AES-GCM-128)"]

    trial_data = [
        df_trials.loc[df_trials["condition"] == cond, "handover_ttff_ms"].dropna().astype(float).to_numpy()
        for cond in order
    ]
    bot_data = [
        df_bots.loc[df_bots["condition"] == cond, "handover_ttff_ms"].dropna().astype(float).to_numpy()
        for cond in order
    ]
    colors = [PALETTE[c] for c in order]

    bp = ax.boxplot(
        trial_data,
        positions=[1, 2],
        widths=0.42,
        patch_artist=True,
        showfliers=False,
        medianprops={"color": "#111827", "linewidth": 2.0},
        whiskerprops={"linewidth": 1.2},
        capprops={"linewidth": 1.2},
    )
    for patch, color in zip(bp["boxes"], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.24)
        patch.set_edgecolor(color)
        patch.set_linewidth(1.5)

    rng = np.random.default_rng(42)
    for idx, (cond, b_vals, t_vals, color) in enumerate(
        zip(order, bot_data, trial_data, colors), start=1
    ):
        # Overlay raw correlated per-bot observations as light jittered scatter
        if b_vals.size > 0:
            jitter = rng.uniform(-0.11, 0.11, size=b_vals.size)
            ax.scatter(
                np.full(b_vals.size, idx) + jitter,
                b_vals,
                color=color,
                alpha=0.55,
                s=28,
                zorder=3,
                edgecolors="white",
                linewidths=0.4,
                label="Per-bot observation" if idx == 1 else None,
            )
        # Overlay independent trial means
        if t_vals.size > 0:
            ax.scatter(
                np.full(t_vals.size, idx),
                t_vals,
                color=color,
                alpha=0.95,
                s=44,
                marker="o",
                zorder=4,
                edgecolors="#111827",
                linewidths=0.7,
                label="Trial mean (n=3)" if idx == 1 else None,
            )

        ms = trial_stats.get(cond, {}).get("handover_ttff_ms", {})
        if ms.get("mean") is not None:
            mean_v = float(ms["mean"])
            lo_err = max(0.0, mean_v - float(ms["ci95_low"]))
            hi_err = max(0.0, float(ms["ci95_high"]) - mean_v)
            ax.errorbar(
                idx + 0.30,
                mean_v,
                yerr=[[lo_err], [hi_err]],
                fmt="D",
                color=color,
                markersize=6.2,
                capsize=5,
                linewidth=1.8,
                zorder=5,
                label=f"{cond}: μ={mean_v:.1f} ms [{ms['ci95_low']:.1f}, {ms['ci95_high']:.1f}]",
            )

    delta_ms = ablation.get("mean_delta_ms")
    ratchet_ms = trial_stats.get("proactive-e2ee", {}).get("ratchet_ms", {}).get("mean")
    n_t = int(trial_stats.get("proactive-e2ee", {}).get("handover_ttff_ms", {}).get("n") or 0)
    n_b = int(df_bots.loc[df_bots["condition"] == "proactive-e2ee", "handover_ttff_ms"].notna().sum())

    subtitle_parts = [sample_subtitle(n_t, n_b)]
    if delta_ms is not None:
        subtitle_parts.append(f"Δ={delta_ms:+.1f} ms ({ablation.get('overhead_pct', 0.0):+.1f}%)")
    if ratchet_ms is not None:
        subtitle_parts.append(f"HKDF ratchet={ratchet_ms:.2f} ms")
    if ablation.get("welch_p_value") is not None:
        subtitle_parts.append(f"Welch p={ablation['welch_p_value']:.3f}")

    ax.set_title(
        "Proactive Handover TTFF: SFrame E2EE vs. Plaintext\n"
        + sample_subtitle(n_t, n_b)
        + ("\n" + " | ".join(subtitle_parts[1:]) if len(subtitle_parts) > 1 else ""),
        fontsize=10.2,
        pad=10,
    )
    ax.set_xticks([1, 2])
    ax.set_xticklabels(labels)
    ax.set_ylabel("Handover Time-to-First-Frame (ms)")
    ax.set_xlim(0.5, 2.65)
    max_y = max(
        float(np.max(np.concatenate([v for v in bot_data if v.size > 0]))) if any(v.size > 0 for v in bot_data) else 100.0,
        max(
            float(trial_stats.get(c, {}).get("handover_ttff_ms", {}).get("ci95_high") or 0.0)
            for c in order
        ),
    )
    ax.set_ylim(0, max_y * 1.24)
    ax.legend(loc="upper right", frameon=True, framealpha=0.94, fontsize=8.0)
    fig.tight_layout()
    fig.savefig(out_path, dpi=300)
    plt.close(fig)


def plot_frame_loss_comparison(
    df_bots: pd.DataFrame,
    trial_stats: dict[str, Any],
    out_path: Path,
) -> None:
    fig, ax = plt.subplots(figsize=(7.6, 5.1), dpi=300)
    order = ["proactive-e2ee", "reactive-crash"]
    labels = ["Proactive E2EE\nHandover", "Reactive Crash\nBaseline (Force-Kill)"]
    x = np.arange(len(order))
    width = 0.34

    surv_means, surv_yerr_lo, surv_yerr_hi, surv_caps = [], [], [], []
    loss_means, loss_yerr_lo, loss_yerr_hi, loss_caps = [], [], [], []
    raw_surv: list[np.ndarray] = []
    raw_loss: list[np.ndarray] = []

    for cond in order:
        b_loss = df_bots.loc[df_bots["condition"] == cond, "frame_loss_pct"].dropna().astype(float).to_numpy()
        raw_loss.append(b_loss)
        raw_surv.append(100.0 - b_loss)

        sm = trial_stats.get(cond, {}).get("frame_survival_pct", {})
        lm = trial_stats.get(cond, {}).get("frame_loss_pct", {})
        s_mean = float(sm.get("mean") or 0.0)
        s_lo = float(sm.get("ci95_low") or 0.0)
        s_hi = float(sm.get("ci95_high") or 0.0)
        l_mean = float(lm.get("mean") or 0.0)
        l_lo = float(lm.get("ci95_low") or 0.0)
        l_hi = float(lm.get("ci95_high") or 0.0)

        surv_means.append(s_mean)
        surv_yerr_lo.append(max(0.0, s_mean - s_lo))
        surv_yerr_hi.append(max(0.0, s_hi - s_mean))
        surv_caps.append(s_hi)

        loss_means.append(l_mean)
        loss_yerr_lo.append(max(0.0, l_mean - l_lo))
        loss_yerr_hi.append(max(0.0, l_hi - l_mean))
        loss_caps.append(l_hi)

    bars_surv = ax.bar(
        x - width / 2,
        surv_means,
        width,
        yerr=[surv_yerr_lo, surv_yerr_hi],
        capsize=5,
        color="#2da44e",
        alpha=0.80,
        edgecolor="#1a7f37",
        label="Frame Survival (%)",
    )
    bars_loss = ax.bar(
        x + width / 2,
        loss_means,
        width,
        yerr=[loss_yerr_lo, loss_yerr_hi],
        capsize=5,
        color="#cf222e",
        alpha=0.80,
        edgecolor="#a40e26",
        label="Frame Loss / Frozen (%)",
    )

    rng = np.random.default_rng(7)
    for i in range(len(order)):
        if raw_surv[i].size > 0:
            ax.scatter(
                np.full(raw_surv[i].size, x[i] - width / 2)
                + rng.uniform(-0.07, 0.07, raw_surv[i].size),
                raw_surv[i],
                color="#0f5132",
                s=22,
                alpha=0.75,
                zorder=4,
            )
        if raw_loss[i].size > 0:
            ax.scatter(
                np.full(raw_loss[i].size, x[i] + width / 2)
                + rng.uniform(-0.07, 0.07, raw_loss[i].size),
                raw_loss[i],
                color="#67060c",
                s=22,
                alpha=0.75,
                zorder=4,
            )

    for bar, val, hi_cap in zip(bars_surv, surv_means, surv_caps):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            min(106.0, hi_cap + 2.6),
            f"{val:.1f}%",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
        )
    for bar, val, hi_cap in zip(bars_loss, loss_means, loss_caps):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            min(106.0, hi_cap + 2.6),
            f"{val:.1f}%",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
        )

    n_t = int(trial_stats.get("proactive-e2ee", {}).get("frame_loss_pct", {}).get("n") or 0)
    n_b = int(df_bots.loc[df_bots["condition"] == "proactive-e2ee", "frame_loss_pct"].notna().sum())

    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Percentage of Encrypted Frames (%)")
    ax.set_ylim(0, 122)
    ax.set_yticks([0, 20, 40, 60, 80, 100])
    ax.set_title(
        "Frame Survival vs. Loss: Proactive E2EE vs. Reactive Crash\n"
        f"{sample_subtitle(n_t, n_b)} | Bootstrap 95% CI [0, 100%]",
        fontsize=10.4,
        pad=10,
    )
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, 0.99), ncol=2, frameon=True, framealpha=0.94, fontsize=9)
    fig.tight_layout()
    fig.savefig(out_path, dpi=300)
    plt.close(fig)


def plot_edos_suppression_summary(flood_trials: list[dict[str, Any]], out_path: Path) -> None:
    fig, ax1 = plt.subplots(figsize=(7.8, 5.1), dpi=300)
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
        width=0.44,
        color=PALETTE["udp-flood-edos"],
        alpha=0.78,
        edgecolor="#9a6700",
        label="UDP Flood Rate (kpps)",
    )
    for bar, k, sup, ff in zip(bars, kpps, suppressed, false_fo):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            k * 0.48,
            f"{k:.1f} kpps\n{sup} suppressed\n{ff} false FO",
            ha="center",
            va="center",
            fontsize=8.3,
            fontweight="bold",
            color="#1f2328",
        )

    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Injected UDP Flood Rate (kpps)", color="#7d4e00")
    ax1.set_ylim(0, max(kpps) * 1.48 if kpps else 100)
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
    ax2.set_ylim(-0.08, 1.24)
    ax2.set_yticks([0.0, 0.2, 0.4, 0.6, 0.7, 0.8, 1.0])
    ax2.tick_params(axis="y", labelcolor="#1f6feb")

    total_ff = sum(false_fo)
    n_trials = len(flood_trials)
    ax1.set_title(
        "Anti-EDoS UDP Flood Discrimination Summary\n"
        f"{sample_subtitle(n_trials, n_trials * 2)} | Total False Failovers: {total_ff}",
        pad=10,
    )

    h1, l1 = ax1.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax1.legend(
        h1 + h2,
        l1 + l2,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.99),
        ncol=2,
        frameon=True,
        framealpha=0.94,
        fontsize=8.2,
    )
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
    parser = argparse.ArgumentParser(
        description="Compute trial-level SFUGUE stats and generate 300 DPI plots."
    )
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--trials-dir", type=Path, default=DEFAULT_TRIALS_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args()

    if not args.csv.exists():
        print(f"[error] Missing CSV input: {args.csv}", file=sys.stderr)
        sys.exit(1)

    apply_pub_style()
    df_bots = pd.read_csv(args.csv)
    df_bots["frame_survival_pct"] = np.where(
        df_bots["frame_loss_pct"].notna(),
        100.0 - df_bots["frame_loss_pct"].astype(float),
        np.nan,
    )

    # Aggregate correlated bots within each trial_id first to prevent pseudoreplication
    agg_cols = [m for m in NUMERIC_METRICS if m in df_bots.columns]
    df_trials = (
        df_bots.groupby(["condition", "trial_id"], as_index=False)[agg_cols]
        .mean(numeric_only=True)
        .sort_values(["condition", "trial_id"])
        .reset_index(drop=True)
    )

    args.output_dir.mkdir(parents=True, exist_ok=True)
    trial_level_stats = summarize_dataframe(df_trials)
    bot_level_stats = summarize_dataframe(df_bots)

    # E2EE ablation comparison over independent trial means
    e2ee_ttff = (
        df_trials.loc[df_trials["condition"] == "proactive-e2ee", "handover_ttff_ms"]
        .dropna()
        .astype(float)
        .to_numpy()
    )
    plain_ttff = (
        df_trials.loc[df_trials["condition"] == "proactive-plaintext", "handover_ttff_ms"]
        .dropna()
        .astype(float)
        .to_numpy()
    )
    ablation: dict[str, Any] = {"aggregation_level": "trial_level"}
    if e2ee_ttff.size > 0 and plain_ttff.size > 0:
        delta = float(np.mean(e2ee_ttff) - np.mean(plain_ttff))
        ablation["n_e2ee_trials"] = int(e2ee_ttff.size)
        ablation["n_plaintext_trials"] = int(plain_ttff.size)
        ablation["mean_e2ee_ms"] = round(float(np.mean(e2ee_ttff)), 4)
        ablation["mean_plaintext_ms"] = round(float(np.mean(plain_ttff)), 4)
        ablation["median_e2ee_ms"] = round(float(np.median(e2ee_ttff)), 4)
        ablation["median_plaintext_ms"] = round(float(np.median(plain_ttff)), 4)
        ablation["mean_delta_ms"] = round(delta, 4)
        ablation["overhead_pct"] = (
            round(100.0 * delta / float(np.mean(plain_ttff)), 2)
            if np.mean(plain_ttff) > 0
            else None
        )
        if e2ee_ttff.size >= 2 and plain_ttff.size >= 2:
            t_res = stats.ttest_ind(e2ee_ttff, plain_ttff, equal_var=False)
            u_res = stats.mannwhitneyu(e2ee_ttff, plain_ttff, alternative="two-sided")
            ablation["welch_t_stat"] = round(float(t_res.statistic), 4)
            ablation["welch_p_value"] = round(float(t_res.pvalue), 6)
            ablation["mannwhitney_u_stat"] = round(float(u_res.statistic), 4)
            ablation["mannwhitney_p_value"] = round(float(u_res.pvalue), 6)

    # Frame loss comparison over independent trial means
    pro_loss = trial_level_stats.get("proactive-e2ee", {}).get("frame_loss_pct", {}).get("mean")
    react_loss = trial_level_stats.get("reactive-crash", {}).get("frame_loss_pct", {}).get("mean")
    frame_loss_comp: dict[str, Any] = {}
    if pro_loss is not None and react_loss is not None:
        frame_loss_comp = {
            "aggregation_level": "trial_level",
            "proactive_e2ee_mean_loss_pct": pro_loss,
            "proactive_e2ee_mean_survival_pct": round(100.0 - pro_loss, 4),
            "reactive_crash_mean_loss_pct": react_loss,
            "reactive_crash_mean_survival_pct": round(100.0 - react_loss, 4),
            "absolute_reduction_pct_pts": round(react_loss - pro_loss, 4),
        }

    flood_trials = load_flood_trial_details(args.trials_dir)
    summary_payload = {
        "inputCsv": str(args.csv.relative_to(REPO_ROOT))
        if args.csv.is_relative_to(REPO_ROOT)
        else str(args.csv),
        "primaryAggregation": "trial_level",
        "bootstrapResamples": BOOTSTRAP_RESAMPLES,
        "bootstrapSeed": BOOTSTRAP_SEED,
        "totalTrials": int(len(df_trials)),
        "totalBotRows": int(len(df_bots)),
        "zeroTrustAllClean": bool((df_bots["zero_trust_status"] == "ZERO_SECRET_MATCHES").all()),
        "totalDecryptionErrors": int(df_bots["decryption_errors"].sum()),
        "trial_level": trial_level_stats,
        "bot_level": bot_level_stats,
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

    plot_ttff_boxplot_ci(df_trials, df_bots, trial_level_stats, ablation, ttff_plot)
    plot_frame_loss_comparison(df_bots, trial_level_stats, loss_plot)
    plot_edos_suppression_summary(flood_trials, edos_plot)

    print(f"[plot] Wrote {stats_path}")
    print(f"[plot] Wrote {ttff_plot}")
    print(f"[plot] Wrote {loss_plot}")
    print(f"[plot] Wrote {edos_plot}")


if __name__ == "__main__":
    main()
