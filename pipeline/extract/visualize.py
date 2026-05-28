r"""
Visualization -- Generate trend charts from extracted metrics.

Produces PNG charts in <corpus_root>/_synthesis/charts/

Stage of the ThreadTrace Correspondence Intelligence pipeline.
"""
import json
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import party_name, corpus_root

sys.setrecursionlimit(10000)  # matplotlib deepcopy bug on Python 3.14

import matplotlib

matplotlib.use("Agg")  # non-interactive backend
import copy

import matplotlib.path

# Monkey-patch Path.__deepcopy__ to avoid infinite recursion on Python 3.14
_orig_path_deepcopy = matplotlib.path.Path.__deepcopy__
def _safe_path_deepcopy(self, memo):
    try:
        return matplotlib.path.Path(
            copy.deepcopy(self.vertices, memo),
            copy.deepcopy(self.codes, memo) if self.codes is not None else None,
        )
    except Exception:
        return _orig_path_deepcopy(self, memo)
matplotlib.path.Path.__deepcopy__ = _safe_path_deepcopy

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np

DATA_DIR = corpus_root() / "_synthesis"
CHART_DIR = DATA_DIR / "charts"
CHART_DIR.mkdir(parents=True, exist_ok=True)

# Stage subfolders
P1_DIR = CHART_DIR / "Pass 1 \u2014 Linguistic & Discourse"
P2_DIR = CHART_DIR / "Pass 2 \u2014 Interpersonal Dynamics"
P3_DIR = CHART_DIR / "Pass 3 \u2014 Pattern Flags"
COMP_DIR = CHART_DIR / "Composite \u2014 Cross-Pass"
for _d in (P1_DIR, P2_DIR, P3_DIR, COMP_DIR):
    _d.mkdir(exist_ok=True)

# ── Load data ────────────────────────────────────────────────────────────

with open(DATA_DIR / "metrics_daily.json", encoding="utf-8") as f:
    rows = json.load(f)

with open(DATA_DIR / "period_flags.json", encoding="utf-8") as f:
    flags = json.load(f)

# Parse dates
for r in rows:
    r["_dt"] = datetime.strptime(r["date"], "%Y-%m-%d")

dates = [r["_dt"] for r in rows]

print(f"Loaded {len(rows)} dates, {len(flags)} flags")

# ── Styling ──────────────────────────────────────────────────────────────

plt.rcParams.update({
    "figure.facecolor": "#1a1a2e",
    "axes.facecolor": "#16213e",
    "axes.edgecolor": "#e0e0e0",
    "axes.labelcolor": "#e0e0e0",
    "text.color": "#e0e0e0",
    "xtick.color": "#e0e0e0",
    "ytick.color": "#e0e0e0",
    "grid.color": "#2a2a4e",
    "grid.alpha": 0.5,
    "legend.facecolor": "#16213e",
    "legend.edgecolor": "#444",
    "figure.dpi": 150,
    "font.size": 9,
})

# Party display names — for human-facing chart text only
NAME_A = party_name("party_a")
NAME_B = party_name("party_b")

PARTY_A_COLOR = "#f48fb1"
PARTY_B_COLOR = "#4fc3f7"
NEUTRAL_COLOR = "#aaa"
ACCENT_RED = "#ef5350"
ACCENT_GREEN = "#66bb6a"
ACCENT_YELLOW = "#ffca28"

def rolling_avg(values, window=30):
    """Compute rolling average, skipping None values."""
    result = []
    buf = []
    for v in values:
        if v is not None:
            buf.append(v)
        else:
            buf.append(None)
        # Take last `window` non-None values
        valid = [x for x in buf[-window:] if x is not None]
        result.append(statistics.mean(valid) if valid else None)
    return result


def date_formatter(ax):
    """Set up date axis formatting."""
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b '%y"))
    ax.tick_params(axis='x', rotation=45)


def add_flag_bands(ax, flag_type, color=ACCENT_RED, alpha=0.08):
    """Add vertical shading for flagged periods."""
    flagged = set(f["date"] for f in flags if f["flag"] == flag_type)
    for r in rows:
        if r["date"] in flagged:
            ax.axvline(r["_dt"], color=color, alpha=alpha, linewidth=0.5)


# Chart-to-stage mapping
_CHART_STAGE = {
    "01": P1_DIR, "02": P1_DIR, "03": P1_DIR,
    "04": P2_DIR, "05": P2_DIR, "06": P2_DIR, "08": P2_DIR,
    "07": COMP_DIR, "14": COMP_DIR,
    "09": P1_DIR, "10": P1_DIR, "12": P1_DIR, "13": P1_DIR,
    "11": P3_DIR,
}

def save_chart(fig, name):
    """Save chart into proper stage subfolder."""
    prefix = name.split("_")[0]
    stage_dir = _CHART_STAGE.get(prefix, CHART_DIR)
    path = stage_dir / f"{name}.png"
    fig.savefig(path, pad_inches=0.3)
    plt.close(fig)
    print(f"  -> {path}")


# ══════════════════════════════════════════════════════════════════════════
# CHART 1: Valence Trajectory
# ══════════════════════════════════════════════════════════════════════════

print("\n1. Valence trajectory...")
fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 10), sharex=True,
                                gridspec_kw={"height_ratios": [3, 1]})

party_b_val = [r.get("party_b_valence_mean") for r in rows]
party_a_val = [r.get("party_a_valence_mean") for r in rows]
overall_val = [r.get("valence_mean") for r in rows]

party_b_roll = rolling_avg(party_b_val)
party_a_roll = rolling_avg(party_a_val)
overall_roll = rolling_avg(overall_val)

# Raw scatter (faint)
ax1.scatter(dates, party_b_val, s=3, alpha=0.15, color=PARTY_B_COLOR, zorder=1)
ax1.scatter(dates, party_a_val, s=3, alpha=0.15, color=PARTY_A_COLOR, zorder=1)

# Rolling averages (bold)
ax1.plot(dates, party_b_roll, color=PARTY_B_COLOR, linewidth=1.8, label=f"{NAME_B} (30d avg)", zorder=3)
ax1.plot(dates, party_a_roll, color=PARTY_A_COLOR, linewidth=1.8, label=f"{NAME_A} (30d avg)", zorder=3)
ax1.plot(dates, overall_roll, color=NEUTRAL_COLOR, linewidth=1.2, linestyle="--",
         label="Overall (30d avg)", alpha=0.6, zorder=2)

ax1.axhline(0, color="#666", linewidth=0.5, linestyle=":")
add_flag_bands(ax1, "escalation_cluster")
ax1.set_ylabel("Mean Valence (-2 to +2)")
ax1.set_title(f"Valence Trajectory — {NAME_B} vs {NAME_A}", fontsize=13, fontweight="bold")
ax1.legend(loc="upper left", fontsize=8)
ax1.set_ylim(-2.2, 2.2)

# Bottom panel: % negative messages
neg_pct = [r.get("pct_any_negative") for r in rows]
neg_roll = rolling_avg(neg_pct)
ax2.fill_between(dates, 0, [n or 0 for n in neg_roll], alpha=0.4, color=ACCENT_RED)
ax2.plot(dates, neg_roll, color=ACCENT_RED, linewidth=1, label="% negative (30d avg)")
ax2.set_ylabel("% Negative")
ax2.set_ylim(0, 60)
ax2.legend(loc="upper left", fontsize=8)
date_formatter(ax2)
save_chart(fig, "01_valence_trajectory")


# ══════════════════════════════════════════════════════════════════════════
# CHART 2: Message Frequency & Engagement
# ══════════════════════════════════════════════════════════════════════════

print("2. Message frequency...")
fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 8), sharex=True,
                                gridspec_kw={"height_ratios": [2, 1]})

party_b_msgs = [r.get("party_b_msgs", 0) for r in rows]
party_a_msgs = [r.get("party_a_msgs", 0) for r in rows]
total_msgs = [r.get("substantive_count", 0) for r in rows]

party_b_m_roll = rolling_avg(party_b_msgs)
party_a_m_roll = rolling_avg(party_a_msgs)
total_roll = rolling_avg(total_msgs)

ax1.fill_between(dates, 0, [e or 0 for e in party_b_m_roll], alpha=0.3, color=PARTY_B_COLOR, label=NAME_B)
ax1.fill_between(dates, [e or 0 for e in party_b_m_roll],
                 [(e or 0)+(a or 0) for e, a in zip(party_b_m_roll, party_a_m_roll)],
                 alpha=0.3, color=PARTY_A_COLOR, label=NAME_A)
ax1.plot(dates, total_roll, color="white", linewidth=1, alpha=0.5)
ax1.set_ylabel("Messages / day (30d avg)")
ax1.set_title("Message Frequency — Stacked Area", fontsize=13, fontweight="bold")
ax1.legend(loc="upper right", fontsize=8)

# Party B's share of conversation
party_b_share = [r.get("msg_ratio_party_b") for r in rows]
share_roll = rolling_avg(party_b_share)
ax2.plot(dates, share_roll, color=PARTY_B_COLOR, linewidth=1.5)
ax2.axhline(50, color="#666", linewidth=0.5, linestyle=":")
ax2.fill_between(dates, 50, [s or 50 for s in share_roll],
                 where=[s is not None and s > 50 for s in share_roll],
                 alpha=0.2, color=PARTY_B_COLOR, interpolate=True)
ax2.fill_between(dates, 50, [s or 50 for s in share_roll],
                 where=[s is not None and s < 50 for s in share_roll],
                 alpha=0.2, color=PARTY_A_COLOR, interpolate=True)
ax2.set_ylabel(f"{NAME_B}'s % of msgs")
ax2.set_ylim(0, 100)
date_formatter(ax2)
save_chart(fig, "02_message_frequency")


# ══════════════════════════════════════════════════════════════════════════
# CHART 3: Gricean Compliance Over Time
# ══════════════════════════════════════════════════════════════════════════

print("3. Gricean compliance...")
fig, axes = plt.subplots(2, 2, layout="constrained", figsize=(18, 10), sharex=True, sharey=True)

for idx, maxim in enumerate(["quantity", "quality", "relation", "manner"]):
    ax = axes[idx // 2, idx % 2]
    
    b_vals = [r.get(f"party_b_gricean_{maxim}") for r in rows]
    a_vals = [r.get(f"party_a_gricean_{maxim}") for r in rows]

    b_roll = rolling_avg(b_vals)
    a_roll = rolling_avg(a_vals)

    ax.scatter(dates, b_vals, s=2, alpha=0.1, color=PARTY_B_COLOR)
    ax.scatter(dates, a_vals, s=2, alpha=0.1, color=PARTY_A_COLOR)
    ax.plot(dates, b_roll, color=PARTY_B_COLOR, linewidth=1.5, label=NAME_B)
    ax.plot(dates, a_roll, color=PARTY_A_COLOR, linewidth=1.5, label=NAME_A)

    add_flag_bands(ax, "party_b_gricean_collapse", ACCENT_RED, 0.15)
    add_flag_bands(ax, "party_a_gricean_collapse", PARTY_A_COLOR, 0.1)
    
    ax.set_title(f"Maxim: {maxim.title()}", fontsize=11)
    ax.set_ylim(-0.2, 3.2)
    ax.axhline(2.0, color="#666", linewidth=0.5, linestyle=":")
    ax.legend(fontsize=7, loc="lower left")
    date_formatter(ax)

fig.suptitle("Gricean Compliance — 4 Maxims Over Time (30d Rolling Avg)", fontsize=13, fontweight="bold")
save_chart(fig, "03_gricean_compliance")


# ══════════════════════════════════════════════════════════════════════════
# CHART 4: Defense Mechanisms — Level Distribution Over Time
# ══════════════════════════════════════════════════════════════════════════

print("4. Defense mechanisms...")
fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 8), sharex=True)

levels = ["mature", "neurotic", "immature", "pathological"]
level_colors = {"mature": ACCENT_GREEN, "neurotic": ACCENT_YELLOW, "immature": "#ff9800", "pathological": ACCENT_RED}

for ax, key, label, color_base in [(ax1, "party_b", NAME_B, PARTY_B_COLOR),
                                    (ax2, "party_a", NAME_A, PARTY_A_COLOR)]:
    for lv in levels:
        vals = [r.get(f"{key}_p1_defense_{lv}", 0) for r in rows]
        roll = rolling_avg(vals)
        ax.plot(dates, roll, color=level_colors[lv], linewidth=1.3, label=lv.title())

    add_flag_bands(ax, f"{key}_defense_escalation", ACCENT_RED, 0.15)
    ax.set_ylabel(f"{label} — Count")
    ax.set_title(f"{label}'s Defense Mechanisms by Level", fontsize=11)
    ax.legend(fontsize=7, ncol=4, loc="upper right")
    date_formatter(ax)

fig.suptitle("Defense Mechanism Level Distribution (30d Rolling Avg)", fontsize=13, fontweight="bold")
save_chart(fig, "04_defense_mechanisms")


# ══════════════════════════════════════════════════════════════════════════
# CHART 5: SASB Cluster Distribution — Heatmap by Quarter
# ══════════════════════════════════════════════════════════════════════════

print("5. SASB cluster heatmap...")

def quarterly_distribution(rows, key):
    """Get cluster distribution by quarter."""
    quarters = defaultdict(Counter)
    for r in rows:
        q = f"{r['_dt'].year}-Q{(r['_dt'].month - 1) // 3 + 1}"
        val = r.get(key, "")
        if val:
            quarters[q][val] += 1
    return quarters

# Collect all clusters
all_party_b_clusters = set()
all_party_a_clusters = set()
for r in rows:
    bc = r.get("party_b_sasb_cluster", "")
    ac = r.get("party_a_sasb_cluster", "")
    if bc:
        all_party_b_clusters.add(bc)
    if ac:
        all_party_a_clusters.add(ac)

all_clusters = sorted(all_party_b_clusters | all_party_a_clusters)
if "unknown" in all_clusters:
    all_clusters.remove("unknown")

for key, label, person_color in [("party_b", NAME_B, PARTY_B_COLOR),
                                  ("party_a", NAME_A, PARTY_A_COLOR)]:
    qd = quarterly_distribution(rows, f"{key}_sasb_cluster")
    quarter_labels = sorted(qd.keys())
    
    # Build matrix: clusters × quarters (percentage)
    matrix = np.zeros((len(all_clusters), len(quarter_labels)))
    for qi, q in enumerate(quarter_labels):
        total_q = sum(qd[q].values())
        for ci, c in enumerate(all_clusters):
            matrix[ci, qi] = 100 * qd[q].get(c, 0) / total_q if total_q else 0
    
    fig, ax = plt.subplots(layout="constrained", figsize=(14, max(6, len(all_clusters) * 0.5)))
    im = ax.imshow(matrix, cmap="YlOrRd", aspect="auto", interpolation="nearest")
    
    ax.set_xticks(range(len(quarter_labels)))
    ax.set_xticklabels(quarter_labels, rotation=45, ha="right", fontsize=7)
    ax.set_yticks(range(len(all_clusters)))
    ax.set_yticklabels(all_clusters, fontsize=8)
    
    plt.colorbar(im, ax=ax, label="% of days", shrink=0.8)
    ax.set_title(f"{label}'s SASB Cluster Distribution by Quarter", fontsize=12, fontweight="bold")

    # Annotate cells
    for ci in range(len(all_clusters)):
        for qi in range(len(quarter_labels)):
            val = matrix[ci, qi]
            if val > 3:
                ax.text(qi, ci, f"{val:.0f}", ha="center", va="center",
                        fontsize=6, color="black" if val < 40 else "white")
    save_chart(fig, f"05_sasb_{key}_heatmap")


# ══════════════════════════════════════════════════════════════════════════
# CHART 6: Polyvagal State Timeline
# ══════════════════════════════════════════════════════════════════════════

print("6. Polyvagal state timeline...")

state_order = ["ventral_vagal", "blended", "sympathetic", "dorsal_vagal"]
state_colors_map = {
    "ventral_vagal": ACCENT_GREEN,
    "blended": ACCENT_YELLOW,
    "sympathetic": "#ff9800",
    "dorsal_vagal": ACCENT_RED,
}

fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 8), sharex=True)

for ax, key, label in [(ax1, "party_b", NAME_B), (ax2, "party_a", NAME_A)]:
    state_vals = []
    valid_dates = []
    for r in rows:
        s = r.get(f"{key}_polyvagal", "")
        if s in state_order:
            state_vals.append(state_order.index(s))
            valid_dates.append(r["_dt"])

    if valid_dates:
        # Scatter with color-coding
        colors = [list(state_colors_map.values())[v] for v in state_vals]
        ax.scatter(valid_dates, state_vals, c=colors, s=8, alpha=0.5, zorder=2)

        # Rolling mode (30-day window)
        roll_mode = []
        for i in range(len(state_vals)):
            window = state_vals[max(0, i-29):i+1]
            mode = Counter(window).most_common(1)[0][0]
            roll_mode.append(mode)
        ax.plot(valid_dates, roll_mode, color="white", linewidth=1.5, alpha=0.7, zorder=3)

    add_flag_bands(ax, f"{key}_polyvagal_dysregulation", ACCENT_RED, 0.15)
    ax.set_yticks(range(len(state_order)))
    ax.set_yticklabels([s.replace("_", " ").title() for s in state_order], fontsize=8)
    ax.set_title(f"{label}'s Polyvagal State", fontsize=11)
    ax.invert_yaxis()
    date_formatter(ax)

fig.suptitle("Polyvagal State Distribution (with 30-day Rolling Mode)", fontsize=13, fontweight="bold")
save_chart(fig, "06_polyvagal_timeline")


# ══════════════════════════════════════════════════════════════════════════
# CHART 7: Escalation & Repair Timeline
# ══════════════════════════════════════════════════════════════════════════

print("7. Escalation & repair timeline...")

fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 8), sharex=True,
                                gridspec_kw={"height_ratios": [1, 1]})

esc_counts = [r.get("escalation_count", 0) for r in rows]
rep_counts = [r.get("repair_count", 0) for r in rows]
rep_success = [r.get("repair_success_count", 0) for r in rows]

esc_roll = rolling_avg(esc_counts)
rep_roll = rolling_avg(rep_counts)
suc_roll = rolling_avg(rep_success)

# Escalations
ax1.bar(dates, esc_counts, width=1.5, color=ACCENT_RED, alpha=0.3, zorder=1)
ax1.plot(dates, esc_roll, color=ACCENT_RED, linewidth=1.8, label="Escalations (30d avg)", zorder=3)
ax1.set_ylabel("Escalations / day")
ax1.set_title("Escalation Frequency", fontsize=11)
ax1.legend(fontsize=8)

# Repairs
ax2.bar(dates, rep_counts, width=1.5, color=ACCENT_GREEN, alpha=0.2, zorder=1)
ax2.plot(dates, rep_roll, color=ACCENT_GREEN, linewidth=1.5, label="Total repairs (30d avg)", zorder=3)
ax2.plot(dates, suc_roll, color=ACCENT_GREEN, linewidth=1.5, linestyle="--",
         label="Successful repairs (30d avg)", alpha=0.7, zorder=3)

# Repair success rate overlay
success_rates = [r.get("repair_success_rate") for r in rows]
sr_roll = rolling_avg(success_rates)
ax2r = ax2.twinx()
ax2r.plot(dates, sr_roll, color=ACCENT_YELLOW, linewidth=1.2, alpha=0.8, label="Success rate %")
ax2r.set_ylabel("Success Rate %", color=ACCENT_YELLOW)
ax2r.set_ylim(0, 110)
ax2r.tick_params(axis='y', labelcolor=ACCENT_YELLOW)

ax2.set_ylabel("Repairs / day")
ax2.set_title("Repair Attempts & Success", fontsize=11)
ax2.legend(fontsize=8, loc="upper left")
ax2r.legend(fontsize=8, loc="upper right")
date_formatter(ax2)

fig.suptitle("Conflict Escalation vs Repair Dynamics", fontsize=13, fontweight="bold")
save_chart(fig, "07_escalation_repair")


# ══════════════════════════════════════════════════════════════════════════
# CHART 8: Complementarity Over Time
# ══════════════════════════════════════════════════════════════════════════

print("8. Complementarity...")

comp_pct = [r.get("complementary_pct") for r in rows]
anti_pct = [r.get("anti_complementary_pct") for r in rows]

comp_roll = rolling_avg(comp_pct)
anti_roll = rolling_avg(anti_pct)

fig, ax = plt.subplots(layout="constrained", figsize=(18, 6))

ax.plot(dates, comp_roll, color=ACCENT_GREEN, linewidth=1.8, label="Complementary %")
ax.plot(dates, anti_roll, color=ACCENT_RED, linewidth=1.8, label="Anti-complementary %")

# Shade gap
comp_vals = [c or 0 for c in comp_roll]
anti_vals = [a or 0 for a in anti_roll]
ax.fill_between(dates, comp_vals, anti_vals,
                where=[c >= a for c, a in zip(comp_vals, anti_vals)],
                alpha=0.15, color=ACCENT_GREEN, interpolate=True)
ax.fill_between(dates, comp_vals, anti_vals,
                where=[c < a for c, a in zip(comp_vals, anti_vals)],
                alpha=0.15, color=ACCENT_RED, interpolate=True)

add_flag_bands(ax, "high_anti_complementarity", ACCENT_RED, 0.06)
ax.set_ylabel("% of Interactions")
ax.set_title("SASB Complementarity vs Anti-Complementarity (30d Rolling Avg)", fontsize=13, fontweight="bold")
ax.legend(fontsize=9)
ax.set_ylim(0, 100)
date_formatter(ax)
save_chart(fig, "08_complementarity")


# ══════════════════════════════════════════════════════════════════════════
# CHART 9: Topic Initiative Balance
# ══════════════════════════════════════════════════════════════════════════

print("9. Topic initiative...")

party_b_ti = [r.get("party_b_topic_init", 0) for r in rows]
party_a_ti = [r.get("party_a_topic_init", 0) for r in rows]

# Party B's share of topic initiatives
ti_share = []
for e, a in zip(party_b_ti, party_a_ti):
    total = (e or 0) + (a or 0)
    ti_share.append(100 * (e or 0) / total if total else None)

ti_roll = rolling_avg(ti_share)

fig, ax = plt.subplots(layout="constrained", figsize=(18, 5))
ax.plot(dates, ti_roll, color=PARTY_B_COLOR, linewidth=1.5)
ax.axhline(50, color="#666", linewidth=0.5, linestyle=":")
ax.fill_between(dates, 50, [t or 50 for t in ti_roll],
                where=[t is not None and t > 50 for t in ti_roll],
                alpha=0.2, color=PARTY_B_COLOR, interpolate=True)
ax.fill_between(dates, 50, [t or 50 for t in ti_roll],
                where=[t is not None and t < 50 for t in ti_roll],
                alpha=0.2, color=PARTY_A_COLOR, interpolate=True)

ax.set_ylabel(f"{NAME_B}'s % of Topic Initiatives")
ax.set_title("Topic Initiative Balance (30d Rolling Avg)", fontsize=13, fontweight="bold")
ax.set_ylim(0, 100)
ax.text(dates[0], 75, f"← {NAME_B} drives", fontsize=8, alpha=0.5)
ax.text(dates[0], 25, f"← {NAME_A} drives", fontsize=8, alpha=0.5, color=PARTY_A_COLOR)
date_formatter(ax)
save_chart(fig, "09_topic_initiative")


# ══════════════════════════════════════════════════════════════════════════
# CHART 10: Speech Act Profiles — Party A vs Party B
# ══════════════════════════════════════════════════════════════════════════

print("10. Speech act profiles...")

sa_types = ["assertive", "directive", "commissive", "expressive", "declarative"]
sa_colors = ["#42a5f5", "#ef5350", "#66bb6a", "#ffca28", "#ab47bc"]

fig, (ax1, ax2) = plt.subplots(1, 2, layout="constrained", figsize=(14, 7))

for ax, key, label, title_color in [(ax1, "party_b", NAME_B, PARTY_B_COLOR),
                                    (ax2, "party_a", NAME_A, PARTY_A_COLOR)]:
    vals = []
    labels = []
    colors = []
    for sa, color in zip(sa_types, sa_colors):
        v_list = [r.get(f"{key}_sa_{sa}_pct", 0) for r in rows if r.get(f"{key}_sa_total", 0) > 0]
        if v_list:
            vals.append(statistics.mean(v_list))
            labels.append(sa.title())
            colors.append(color)

    bars = ax.barh(labels, vals, color=colors, alpha=0.8)
    ax.set_xlabel("Average % of Speech Acts")
    ax.set_title(f"{label}'s Speech Act Profile", fontsize=12, fontweight="bold",
                 color=title_color)
    
    for bar, val in zip(bars, vals):
        ax.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height()/2,
                f"{val:.1f}%", va="center", fontsize=9)
    
    ax.set_xlim(0, max(vals) * 1.15 if vals else 100)

fig.suptitle("Speech Act Distribution (Searle Classification)", fontsize=13, fontweight="bold")
save_chart(fig, "10_speech_act_profiles")


# ══════════════════════════════════════════════════════════════════════════
# CHART 11: Combined Flag Density Timeline
# ══════════════════════════════════════════════════════════════════════════

print("11. Flag density timeline...")

# Count flags per date
flag_by_date = Counter(f["date"] for f in flags)
flag_dates = []
flag_counts = []
for r in rows:
    flag_dates.append(r["_dt"])
    flag_counts.append(flag_by_date.get(r["date"], 0))

flag_roll = rolling_avg(flag_counts)

# Color-code by flag type
flag_types = ["escalation_cluster", "party_b_polyvagal_dysregulation", "party_b_gricean_collapse",
              "high_anti_complementarity", "party_b_defense_escalation", "party_a_polyvagal_dysregulation",
              "party_a_gricean_collapse", "party_a_defense_escalation"]
ft_colors = [ACCENT_RED, "#ff9800", ACCENT_YELLOW, "#ce93d8", "#4fc3f7",
             "#f48fb1", "#a5d6a7", "#bcaaa4"]

fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 9), sharex=True,
                                gridspec_kw={"height_ratios": [1, 2]})

# Top: total flag density
ax1.bar(flag_dates, flag_counts, width=1.5, color=ACCENT_RED, alpha=0.4)
ax1.plot(flag_dates, flag_roll, color=ACCENT_RED, linewidth=1.5)
ax1.set_ylabel("Flags / day")
ax1.set_title("Flag Density Over Time", fontsize=11)

# Bottom: stacked flag types by quarter
quarters = sorted(set(f"{r['_dt'].year}-Q{(r['_dt'].month-1)//3+1}" for r in rows))
q_dates = []
for q in quarters:
    y, qn = q.split("-Q")
    month = (int(qn) - 1) * 3 + 2  # middle of quarter
    q_dates.append(datetime(int(y), month, 15))

bottom = np.zeros(len(quarters))
for ft, fc in zip(flag_types, ft_colors):
    counts = []
    for q in quarters:
        y, qn = q.split("-Q")
        start_m = (int(qn) - 1) * 3 + 1
        end_m = start_m + 2
        c = sum(1 for f in flags if f["flag"] == ft and f["date"][:4] == y
                and start_m <= int(f["date"][5:7]) <= end_m)
        counts.append(c)
    ax2.bar(q_dates, counts, bottom=bottom, width=60, color=fc, alpha=0.75,
            label=ft.replace("_", " ").title())
    bottom += np.array(counts)

ax2.set_ylabel("Flag Count per Quarter")
ax2.set_title("Flag Distribution by Type and Quarter", fontsize=11)
ax2.legend(fontsize=7, ncol=2, loc="upper left")
date_formatter(ax2)

fig.suptitle("Behavioral Flag Analysis", fontsize=13, fontweight="bold")
save_chart(fig, "11_flag_density")


# ══════════════════════════════════════════════════════════════════════════
# CHART 12: Response Latency Patterns
# ══════════════════════════════════════════════════════════════════════════

print("12. Response latency...")

party_b_resp_mean = [r.get("party_b_resp_mean_min") for r in rows]
party_a_resp_mean = [r.get("party_a_resp_mean_min") for r in rows]

party_b_resp_roll = rolling_avg(party_b_resp_mean)
party_a_resp_roll = rolling_avg(party_a_resp_mean)

fig, ax = plt.subplots(layout="constrained", figsize=(18, 6))

# Cap display at 120 min for readability
cap = 120
party_b_capped = [min(v, cap) if v is not None else None for v in party_b_resp_roll]
party_a_capped = [min(v, cap) if v is not None else None for v in party_a_resp_roll]

ax.plot(dates, party_b_capped, color=PARTY_B_COLOR, linewidth=1.5, label=f"{NAME_B} (30d avg)")
ax.plot(dates, party_a_capped, color=PARTY_A_COLOR, linewidth=1.5, label=f"{NAME_A} (30d avg)")

ax.set_ylabel("Mean Response Time (minutes)")
ax.set_title("Response Latency Over Time (30d Rolling Avg, capped at 120min)", fontsize=13, fontweight="bold")
ax.legend(fontsize=9)
ax.set_ylim(0, cap + 5)
date_formatter(ax)
save_chart(fig, "12_response_latency")


# ══════════════════════════════════════════════════════════════════════════
# CHART 13: Topic Selectivity — Deflection & Ignoring Rates
# ══════════════════════════════════════════════════════════════════════════

print("13. Topic selectivity...")

fig, (ax1, ax2) = plt.subplots(2, 1, layout="constrained", figsize=(18, 8), sharex=True)

for ax, key, label, color in [(ax1, "party_b", NAME_B, PARTY_B_COLOR),
                               (ax2, "party_a", NAME_A, PARTY_A_COLOR)]:
    engaged = [r.get(f"{key}_ts_engaged_pct") for r in rows]
    deflected = [r.get(f"{key}_ts_deflected_pct") for r in rows]
    ignored = [r.get(f"{key}_ts_ignored_pct") for r in rows]

    engaged_roll = rolling_avg(engaged)
    deflected_roll = rolling_avg(deflected)
    ignored_roll = rolling_avg(ignored)

    ax.plot(dates, engaged_roll, color=ACCENT_GREEN, linewidth=1.5, label="Engaged")
    ax.plot(dates, deflected_roll, color=ACCENT_YELLOW, linewidth=1.5, label="Deflected")
    ax.plot(dates, ignored_roll, color=ACCENT_RED, linewidth=1.5, label="Ignored")

    ax.set_ylabel("% of Topics")
    ax.set_title(f"{label}'s Topic Response Patterns", fontsize=11)
    ax.legend(fontsize=8, ncol=3)
    ax.set_ylim(0, 100)
    date_formatter(ax)

fig.suptitle("Topic Selectivity — How Each Party Responds to the Other Party's Topics (30d Rolling Avg)",
             fontsize=12, fontweight="bold")
save_chart(fig, "13_topic_selectivity")


# ══════════════════════════════════════════════════════════════════════════
# CHART 14: Multi-dimensional Crisis Index
# ══════════════════════════════════════════════════════════════════════════

print("14. Crisis index composite...")

# Composite "crisis index" from multiple dimensions
crisis_scores = []
for r in rows:
    score = 0
    # Negative valence contribution
    v = r.get("valence_mean")
    if v is not None and v < 0:
        score += abs(v) * 2  # weight negative valence
    
    # Escalations
    score += r.get("escalation_count", 0) * 1.5
    
    # Defense mechanism level (pathological/immature weighted)
    for person in ["party_a", "party_b"]:
        score += r.get(f"{person}_p1_defense_pathological", 0) * 3
        score += r.get(f"{person}_p1_defense_immature", 0) * 1
    
    # Gricean collapse (low cooperation)
    for person in ["party_a", "party_b"]:
        g_avg = r.get(f"{person}_gricean_avg")
        if g_avg is not None and g_avg < 1.5:
            score += (1.5 - g_avg) * 2
    
    # Anti-complementarity
    anti = r.get("anti_complementary_pct")
    if anti is not None and anti > 50:
        score += (anti - 50) / 10
    
    # Failed repairs
    rc = r.get("repair_count", 0)
    rs = r.get("repair_success_count", 0)
    if rc > 0:
        fail_rate = 1 - (rs / rc)
        score += fail_rate * rc * 0.5
    
    crisis_scores.append(score)

crisis_roll = rolling_avg(crisis_scores)

fig, ax = plt.subplots(layout="constrained", figsize=(18, 6))

# Background gradient
ax.fill_between(dates, 0, [c or 0 for c in crisis_roll], alpha=0.3,
                color=ACCENT_RED, zorder=1)
ax.plot(dates, crisis_roll, color=ACCENT_RED, linewidth=2, zorder=3)

# Mark top 15 most-flagged dates
flag_by_date = Counter(f["date"] for f in flags)
top_dates = [d for d, c in flag_by_date.most_common(15)]
for r in rows:
    if r["date"] in top_dates:
        idx = [rr["date"] for rr in rows].index(r["date"])
        ax.annotate(r["date"], (r["_dt"], crisis_scores[idx]),
                    fontsize=5, rotation=45, alpha=0.7,
                    arrowprops=dict(arrowstyle="-", color="#aaa", lw=0.3),
                    textcoords="offset points", xytext=(0, 10))

ax.set_ylabel("Crisis Index (composite score)")
ax.set_title("Multi-Dimensional Crisis Index — Composite Distress Signal",
             fontsize=13, fontweight="bold")
date_formatter(ax)
save_chart(fig, "14_crisis_index")


# ══════════════════════════════════════════════════════════════════════════
# Summary
# ══════════════════════════════════════════════════════════════════════════

print(f"\n{'='*60}")
print(f"Generated {len(list(CHART_DIR.glob('*.png')))} charts in {CHART_DIR}")
print(f"{'='*60}")
