import argparse
from decimal import Decimal
from pathlib import Path

import matplotlib as mpl

mpl.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.font_manager import FontProperties
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.textpath import TextPath
from matplotlib.ticker import NullLocator, PercentFormatter

from src.score import EXPERIMENTS, summarize


INK = "#333333"
TEAL = "#00a088"
RED = "#e64b35"
SALMON = "#f39b7f"
NAVY = "#3c5488"
SLATE = "#8491b4"
CYAN = "#4dbbd5"
BLUE = "#56b4e9"
GOLD = "#e69f00"
STYLE = {
    "font.family": "serif",
    "font.serif": ["Times New Roman", "Liberation Serif", "DejaVu Serif"],
    "font.size": 11,
    "text.color": INK,
    "axes.labelcolor": INK,
    "axes.edgecolor": INK,
    "axes.linewidth": 0.65,
    "axes.spines.right": False,
    "axes.spines.top": False,
    "xtick.color": INK,
    "ytick.color": INK,
    "xtick.major.size": 3,
    "ytick.major.size": 3,
    "grid.color": "#dcdcdc",
    "grid.linewidth": 0.55,
    "grid.linestyle": ":",
    "legend.fontsize": 10,
    "legend.frameon": False,
    "hatch.linewidth": 0.55,
    "pdf.fonttype": 42,
}


COLUMN = 3.34
METHOD_COLORS = {"Direct": SLATE, "Codex": RED, "Claude Code": GOLD,
                 "DeepPrep": "#2e8b8b", "FlowETL": CYAN, "Text-to-Pipeline": NAVY}
BACKBONE_MARKERS = {"GPT-6 Luna": "D", "Claude Haiku 5.5": "P", "Gemma-4-31B-it": "o",
                    "Qwen3.8-27B": "s", "Qwen3.5-9B": "^"}
LLM_COLORS = (NAVY, TEAL, BLUE, GOLD)
FORWARD_HATCH = "//"
BACKWARD_HATCH = r"\\"
CROSS_HATCH = "xx"
VERTICAL_HATCH = "||"
HORIZONTAL_HATCH = "--"
DOT_HATCH = ".."
METHOD_HATCHES = {"Direct": "", "Codex": FORWARD_HATCH, "Claude Code": DOT_HATCH,
                  "DeepPrep": CROSS_HATCH, "FlowETL": VERTICAL_HATCH,
                  "Text-to-Pipeline": BACKWARD_HATCH}
MUTED_GREEN = "#91b6a0"
POSITIVE = "#007b65"
NEGATIVE = "#b42318"
TOPOLOGY_LABELS = {"chain": "Chain", "dag": "DAG"}


def bar(ax, x, values, color, hatch="", **kwargs):
    if hatch in ("/", "\\"):
        hatch *= 2
    return ax.bar(x, values, color=color, hatch=hatch, edgecolor=INK, linewidth=0.55,
                  zorder=3, **kwargs)


def percent_axis(ax, top, *, plain=False):
    ax.set_ylim(0, top)
    ax.set_yticks([tick for tick in (0, 25, 50, 75, 100) if tick <= top])
    if not plain:
        ax.yaxis.set_major_formatter(PercentFormatter(100, decimals=0))
    ax.set_axisbelow(True)
    ax.grid(axis="y")


def top_legend(fig, handles, *, ncol, framed=False):
    legend = fig.legend(handles=handles, loc="outside upper center", ncol=ncol, frameon=framed,
                        fancybox=False, handlelength=1.45, handletextpad=0.35, columnspacing=1.15)
    if framed:
        legend.get_frame().set(edgecolor="#777777", linewidth=0.55)


def display_name(name):
    label, separator, backbone = name.partition(" / ")
    label = {"DeepPrep": "DeepPrep (w/o PAT)"}.get(label, label)
    return f"{label}{separator}{backbone}"


def row_ordered_handles(handles, columns):
    # Matplotlib fills legend columns from top to bottom.
    return [handle for col in range(columns) for handle in handles[col::columns]]


def hatch_ink(color, hatch):
    red, green, blue = mpl.colors.to_rgb(color)
    luminance = .2126 * red + .7152 * green + .0722 * blue
    return "#d7dce0" if hatch and luminance < .38 else INK


def set_bar_hatches(patches, hatches):
    for patch, hatch in zip(patches, hatches, strict=True):
        patch.set_hatch(hatch)
        patch.set_edgecolor(hatch_ink(patch.get_facecolor(), hatch))


def swatches(series):
    return [Patch(facecolor=color, edgecolor=hatch_ink(color, hatch), hatch=hatch, linewidth=.55, label=label)
            for label, color, hatch in series]


def panel(ax, title):
    ax.set_title(title, loc="left", fontsize=8.5, pad=3)


def grouped_bar_offsets(series_count):
    width = .80 / series_count
    return width, width * (np.arange(series_count) - (series_count - 1) / 2)


def grouped_bars(ax, names, values, series, ylabel):
    x = np.arange(len(names))
    width, offsets = grouped_bar_offsets(len(series))
    for i, column in enumerate(values):
        _, color, hatch = series[i]
        positions = x + offsets[i]
        bars = bar(ax, positions, [np.nan if value is None else value for value in column],
                   color, width=width)
        set_bar_hatches(bars.patches, [hatch] * len(column))
        for position, value in zip(positions, column, strict=True):
            if value is None:
                ax.text(position, 1.3, "N/A", fontsize=7, rotation=90, ha="center", va="bottom")
            else:
                ax.annotate(f"{value:.1f}", (position, value), xytext=(0, 3),
                            textcoords="offset points", ha="center", va="bottom", fontsize=7.5)
    ax.set_xlim(-.65, max(x) + .65)
    percent_axis(ax, 100)
    ax.set_ylabel(ylabel)


def stacked_token_bars(ax, positions, group, fills, method_hatches, width, *, mark_incomplete=True, label_size=7.5):
    usage = [row["tokens"] for row in group]
    inputs, outputs = ([row[key] / 1000 if row[key] is not None else np.nan for row in usage]
                       for key in ("input", "output"))
    input_bars = bar(ax, positions, inputs, fills, width=width)
    output_bars = bar(ax, positions, outputs, fills, width=width, bottom=inputs)
    set_bar_hatches(input_bars.patches, method_hatches)
    set_bar_hatches(output_bars.patches, [HORIZONTAL_HATCH] * len(usage))
    direct_total = usage[0]["total"]
    for i, (position, row) in enumerate(zip(positions, usage, strict=True)):
        total = row["total"]
        height = total / 1000 if total is not None else 0
        missing = "*" if mark_incomplete and row["n"] < row["planned"] else ""
        label = (f"{height:,.1f}" if total is not None else "N/A") + missing
        ax.annotate(label, (position, height), xytext=(0, 2), textcoords="offset points",
                    ha="center", va="bottom", fontsize=label_size)
        if i > 0 and total is not None and direct_total:
            ax.annotate(f"{total / direct_total:.2f}×", (position, height),
                        xytext=(0, 12), textcoords="offset points", ha="center", va="bottom",
                        fontsize=label_size, fontweight="bold", color=POSITIVE)


def agent_token_legend(fig, colors, *, columns=None):
    keys = [(display_name(method), color, METHOD_HATCHES[method]) for method, color in colors.items()]
    keys += [("Input tokens", "white", ""), ("Output Tokens", "white", HORIZONTAL_HATCH)]
    if columns is None:
        columns = 4 if len(colors) > 3 else 3
    top_legend(fig, row_ordered_handles(swatches(keys), columns), ncol=columns)


def place_bar_label(label, renderer, occupied, minimum_bottom):
    x, y = label.get_position()
    font_size = label.get_fontsize()
    pixels_per_point = renderer.points_to_pixels(1)
    gap = renderer.points_to_pixels(.85)
    obstacles = sorted(occupied, key=lambda box: box.y0)
    options = []
    for size in (font_size, font_size - .3, font_size - .6, font_size - .9, font_size - 1.2):
        label.set_fontsize(size)
        box = label.get_window_extent(renderer)
        initial = box.y0
        box = box.translated(0, max(0, minimum_bottom - initial))
        for other in obstacles:
            if (box.x0 < other.x1 + gap and box.x1 > other.x0 - gap
                    and box.y0 < other.y1 + gap and box.y1 > other.y0 - gap):
                box = box.translated(0, other.y1 + gap - box.y0)
        shift = (box.y0 - initial) / pixels_per_point
        options.append((shift + 2 * (font_size - size), size, shift, box))

    _, size, shift, box = min(options, key=lambda option: option[0])
    label.set_fontsize(size)
    label.set_position((x, y + shift))
    occupied.append(box)
    return box


def separate_bar_labels(axis, renderer):
    labels_by_bar = {}
    for label in axis.texts:
        labels_by_bar.setdefault(label.xy, []).append(label)
    groups = sorted(labels_by_bar.values(), key=lambda labels: labels[0].xy[1])
    occupied = [bar.get_window_extent(renderer) for bar in axis.patches]

    # Place the measured values first so they stay close to the bar tops.
    values = [place_bar_label(labels[0], renderer, occupied, 0) for labels in groups]
    for labels, value in zip(groups, values, strict=True):
        if len(labels) == 2:
            place_bar_label(labels[1], renderer, occupied, value.y1 + renderer.points_to_pixels(.65))


def label_range(bounds):
    low, high = bounds
    return f"{low}+" if high is None else str(low) if low == high else f"{low}–{high}"


def agent_construction_performance_and_total_tokens(data):
    fig, (ca_ax, token_ax) = plt.subplots(2, 1, figsize=(COLUMN, 4.05), sharex=True,
                                         layout="constrained")
    results = data["construction"]
    backbones = list(data["agents"])
    centers = []
    start = 0
    for backbone, agent_names in data["agents"].items():
        methods = ["Direct", *agent_names]
        names = [backbone, *[f"{agent} / {backbone}" for agent in agent_names]]
        group = [results[name] for name in names]
        positions = start + np.arange(len(group))
        centers.append(positions.mean())
        start = positions[-1] + 1.28
        width = .70
        fills = [METHOD_COLORS[method] for method in methods]
        hatches = [METHOD_HATCHES[method] for method in methods]
        accuracy = [row["metrics"]["ca"] for row in group]
        bars = bar(ca_ax, positions, accuracy, fills, width=width)
        set_bar_hatches(bars.patches, hatches)
        labels = [f"{ca:.1f}" for ca in accuracy]
        ca_ax.bar_label(bars, labels=labels, padding=1.5, fontsize=6.8)
        baseline = Decimal(labels[0])
        for position, ca, label in zip(positions[1:], accuracy[1:], labels[1:], strict=True):
            delta = Decimal(label) - baseline
            ca_ax.annotate(f"{delta:+.1f}".replace("-", "−"), (position, ca),
                           xytext=(0, 11), textcoords="offset points", ha="center",
                           va="bottom", color=NEGATIVE if delta < 0 else POSITIVE,
                           fontweight="bold", fontsize=6.8)
        stacked_token_bars(token_ax, positions, group, fills, hatches, width,
                           mark_incomplete=False, label_size=6.8)

    percent_axis(ca_ax, 100)
    ca_ax.set_ylabel("CA (%)")
    panel(ca_ax, "(a) Construction Performance of Agents")
    labels = {
        "GPT-6 Luna": "GPT-6\nLuna",
        "Claude Haiku 5.5": "Claude\nHaiku 5.5",
        "Gemma-4-31B-it": "Gemma-4-\n31B-it",
        "Qwen3.8-27B": "Qwen3.8-\n27B",
        "Qwen3.5-9B": "Qwen3.5-\n9B",
    }
    token_ax.set_xticks(centers, [labels.get(name, name) for name in backbones])
    token_ax.set(xlabel="Backbone LLM", ylabel="Tokens per task (K)",
                 xlim=(-.55, positions[-1] + .55), ylim=(0, 510), yticks=np.arange(0, 501, 100))
    token_ax.grid(axis="y")
    token_ax.set_axisbelow(True)
    panel(token_ax, "(b) Token Consumption of Agents")
    agent_token_legend(fig, METHOD_COLORS, columns=3)
    for axis in (ca_ax, token_ax):
        for annotation in axis.texts:
            annotation.set_in_layout(False)
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    for axis in (ca_ax, token_ax):
        separate_bar_labels(axis, renderer)
    return fig


def total_token_tradeoff(data):
    fig, ax = plt.subplots(figsize=(COLUMN, 2.95), layout="constrained")
    methods = [method for method in METHOD_COLORS if method != "Direct"]
    ax.axvline(1, color=SLATE, linewidth=.9, linestyle="--")
    ax.axhline(0, color=SLATE, linewidth=.9, linestyle="--")
    measured = [(row, row["tokens"]["total"]["ratio"]) for row in data["tradeoff"]
                if row["tokens"]["total"]["ratio"] is not None]
    for row, ratio in measured:
        ax.scatter(ratio, row["ca_gain_pp"], s=35, c=METHOD_COLORS[row["agent"]],
                   marker=BACKBONE_MARKERS[row["backbone"]], edgecolor=INK, linewidth=.48, zorder=4)

    highlights = [(max(measured, key=lambda pair: pair[0]["ca_gain_pp"]), (8, -2), "left"),
                  (max(measured, key=lambda pair: pair[1]), (17, 47), "right"),
                  (min(measured, key=lambda pair: pair[0]["ca_gain_pp"]), (-12, 13), "right")]
    seen = set()
    for (row, ratio), offset, align in highlights:
        configuration = (row["agent"], row["backbone"])
        if configuration in seen:
            continue
        seen.add(configuration)
        delta = f"{row['ca_gain_pp']:+.1f}".replace("-", "−")
        ax.annotate(f"{ratio:.2f}×, {delta}",
                    (ratio, row["ca_gain_pp"]), xytext=offset, textcoords="offset points",
                    ha=align, va="center", fontsize=7.5,
                    bbox=dict(facecolor="white", edgecolor="none", alpha=.94, pad=1),
                    arrowprops=dict(arrowstyle="-", color=SLATE, linewidth=.8), zorder=5)
    ax.set(xlabel="Agent / Direct Mean Total Tokens (×)", ylabel="CA Gain over Direct")
    ax.grid()
    ax.set_axisbelow(True)
    ax.margins(x=.12, y=.15)
    ax.set_xticks([1, 3, 5, 7, 9])
    handles = swatches([(display_name(name), METHOD_COLORS[name], "") for name in methods])
    handles.extend(Line2D([], [], marker=BACKBONE_MARKERS[backbone], color=INK, linestyle="none",
                          markerfacecolor="white", label=backbone, markersize=7)
                   for backbone in data["agents"])
    top_legend(fig, handles, ncol=2)
    return fig


def agent_optimization_performance_and_stacked_tokens(data):
    results = data["optimization"]
    pairs = [(backbone, method, results[backbone], results[f"{method} / {backbone}"])
             for backbone, methods in data["agents"].items() for method in methods
             if f"{method} / {backbone}" in results]
    colors = {"Direct": "#c8cdd3", "Codex": "#7db9ab", "Claude Code": "#93b0d0"}
    panels = (
        ("osr", "OSR (%)", 100, np.arange(0, 101, 25), ".1f", "%"),
        ("gms", "GMS (×)", 1.72, np.arange(0, 1.51, .5), ".3f", ""),
        ("ror", "ROR (%)", 100, np.arange(0, 101, 25), ".1f", "%"),
    )
    fig, axes = plt.subplots(2, 2, figsize=(COLUMN, 3.35), layout="constrained")
    backbones = [backbone.replace(" Luna", "\nLuna").replace(" Haiku", "\nHaiku") for backbone, *_ in pairs]
    width, offsets = .34, np.array([-.22, .22])
    for k, (ax, spec) in enumerate(zip(axes.flat[:3], panels, strict=True)):
        key, title, ceiling, ticks, precision, suffix = spec
        if key == "gms":
            ax.axhline(1, color=SLATE, linewidth=.9, linestyle="--")
        for j, (_, method, direct, assisted) in enumerate(pairs):
            positions = j + offsets
            values = [row["metrics"][key] for row in (direct, assisted)]
            fills = [colors["Direct"], colors[method]]
            hatches = [METHOD_HATCHES["Direct"], METHOD_HATCHES[method]]
            bars = bar(ax, positions, values, fills, width=width)
            set_bar_hatches(bars.patches, hatches)
            ax.bar_label(bars, labels=[f"{value:{precision}}{suffix}" for value in values],
                         padding=1.5, fontsize=7.3)
            delta = values[1] - values[0]
            change = f"{delta:+{precision}}".replace("-", "−")
            annotation_color = NEGATIVE if delta < 0 else POSITIVE
            ax.annotate(change, (positions[1], values[1]), xytext=(0, 11), textcoords="offset points",
                        ha="center", va="bottom", color=annotation_color, fontsize=7.5, fontweight="bold")
        ax.set(ylim=(0, ceiling * 1.12), yticks=ticks)
        if suffix == "%":
            ax.yaxis.set_major_formatter(mpl.ticker.PercentFormatter(100, decimals=0))
        panel(ax, f"({chr(97 + k)}) {title}")

    token_ax = axes.flat[3]
    for j, (_, method, direct, assisted) in enumerate(pairs):
        fills = [colors["Direct"], colors[method]]
        hatches = [METHOD_HATCHES["Direct"], METHOD_HATCHES[method]]
        stacked_token_bars(token_ax, j + offsets, (direct, assisted), fills, hatches, width)
    token_ax.set(ylim=(0, 240), yticks=np.arange(0, 201, 50))
    panel(token_ax, "(d) Tokens per task (K)")
    for ax in axes.flat:
        ax.set_xticks(np.arange(len(pairs)), backbones)
        ax.set_xlim(-.5, len(pairs) - .5)
        ax.grid(axis="y")
        ax.set_axisbelow(True)
    agent_token_legend(fig, colors)
    return fig


def eac_construction_accuracy(data):
    groups = [(group, [name for name in names if name in data["eac"]], color, hatch)
              for (group, names), color, hatch in zip(data["llms"].items(), LLM_COLORS,
                                                    (CROSS_HATCH, FORWARD_HATCH, BACKWARD_HATCH, DOT_HATCH), strict=True)]
    names = [name for _, models, _, _ in groups for name in models]
    x = np.arange(len(names))
    colors = [color for _, models, color, _ in groups for _ in models]
    hatches = [hatch for _, models, _, hatch in groups for _ in models]
    accuracy = [data["eac"][name]["ca"] for name in names]
    fig, ax = plt.subplots(figsize=(COLUMN, 2.97), layout="constrained")
    bars = ax.barh(x, accuracy, color=colors, height=.66, linewidth=.5, zorder=3)
    set_bar_hatches(bars.patches, hatches)
    ax.bar_label(bars, fmt="%.1f%%", padding=2, fontsize=7.3)
    ax.set_yticks(x, [display_name(name) for name in names])
    ax.invert_yaxis()
    ax.set(xlim=(0, 57), xticks=range(0, 51, 10), xlabel="CA (%)")
    ax.grid(axis="x")
    ax.set_axisbelow(True)
    keys = [(group, color, hatch) for group, models, color, hatch in groups if models]
    top_legend(fig, swatches(keys), ncol=4)
    return fig


def eac_top5_speedup_cdf(data):
    fig, axes = plt.subplots(2, 1, figsize=(COLUMN, 3.95), sharex=True, sharey=True, layout="constrained")
    styles = [(NAVY, "--"), ("#7956a3", "-."), (RED, "-"), (TEAL, ":"), (GOLD, "-")]
    selected = {name: data["eac"][name]["speedups"] for name in data["eac_curves"]
                if name in data["eac"] and data["eac"][name]["speedups"]["initial"]}
    samples = [value for speedups in selected.values() for values in speedups.values() for value in values]
    low, high = 2 ** np.floor(np.log2(min(samples) / 1.05)), 2 ** np.ceil(np.log2(max(samples) * 1.05))
    ticks = [.03125, .125, .5, 1, 2, 8, 32]
    fig.supylabel("CDF (%)", fontsize=8)
    panels = (("initial", "(a) Initial workflows"),
              ("reference", "(b) Reference optimized workflows"))
    handles = []
    for ax, (role, title) in zip(axes, panels, strict=True):
        at_parity = []
        for (name, speedups), (color, linestyle) in zip(selected.items(), styles):
            values = speedups[role]
            ratios, counts = np.unique(values, return_counts=True)
            cumulative = 100 * np.cumsum(counts) / len(values)
            line, = ax.step(np.r_[low, ratios, high], np.r_[0, cumulative, 100],
                            where="post", color=color, linestyle=linestyle, linewidth=1.35,
                            label=f"{display_name(name)} (n = {len(values)})")
            if role == "initial":
                handles.append(line)
            at_parity.append((100 * np.searchsorted(values, 1, side="right") / len(values), color))

        ax.axvline(1, color=SLATE, linestyle="--", linewidth=.9)
        last_y = 0
        for value, color in sorted(at_parity):
            label_y = max(value, last_y + 10)
            ax.plot(1, value, marker="o", markersize=3.2, color=color, zorder=4)
            ax.annotate(f"{value:.1f}%", (1, value), xytext=(2.35, label_y),
                        ha="left", va="center", color=color, fontsize=7.5, fontweight="bold",
                        bbox=dict(facecolor="white", edgecolor="none", alpha=.92, pad=.6),
                        arrowprops=dict(arrowstyle="-", color=color, linewidth=.65))
            last_y = label_y

        ax.set_xscale("log")
        ax.set_xticks([tick for tick in ticks if low <= tick <= high],
                      ["1/32×" if tick == .03125 else f"{tick:g}×" for tick in ticks if low <= tick <= high])
        ax.set_xlim(low, high)
        ax.xaxis.set_minor_locator(NullLocator())
        percent_axis(ax, 100)
        ax.grid(axis="x")
        panel(ax, title)
    axes[-1].set_xlabel("Speedup (×)")
    top_legend(fig, handles, ncol=2)
    return fig


def construction_structure_gains(data):
    groups = data["construction_by_category"]
    series = [("Chain", SALMON, FORWARD_HATCH), ("DAG", CYAN, VERTICAL_HATCH)]
    values = [[group[topology] for group in groups.values()] for topology in ("chain", "dag")]

    fig, axis = plt.subplots(figsize=(COLUMN, 1.92), layout="constrained")
    grouped_bars(axis, list(groups), values, series, "CA (%)")
    # Keep the DAG labels clear of the taller Chain bars.
    for annotation in axis.texts[len(groups):]:
        annotation.set_position((1.3, 3))
    agent_labels = {"Data Preparation Agents": "Data\nPrep.\nAgents",
                    "General-purpose Agents": "General-\npurpose\nAgents"}
    labels = [agent_labels.get(name, name.replace("-scale", "").replace(" LLMs", "\nLLMs"))
              for name in groups]
    axis.set_xticks(range(len(groups)), labels, rotation=0, ha="center")

    for x, (chain, dag) in enumerate(zip(*values, strict=True)):
        delta = round(chain, 1) - round(dag, 1)
        arrow = "↑" if delta > 0 else "↓" if delta < 0 else ""
        axis.annotate(f"{arrow}{abs(delta):.1f}", (x, max(chain, dag)), xytext=(0, 15),
                      textcoords="offset points", ha="center", va="bottom",
                      fontsize=7.5, color=POSITIVE, fontweight="bold",
                      bbox=dict(boxstyle="round,pad=.2", facecolor="#d9efeb", edgecolor="none"))
    top_legend(fig, swatches(series), ncol=2)
    return fig


def construction_complexity_by_method(data):
    groups = data["construction_by_category"]
    colors = (*LLM_COLORS, SLATE, INK, RED)
    markers = ("o", "s", "^", "v", "D", "P", "X")
    linestyles = ("-", "--", "-.", ":", "-", "--", "-")

    fig, axes = plt.subplots(1, 2, figsize=(COLUMN, 2.0), sharey=True, layout="constrained")
    measures = (("steps", "(a) Workflow steps"), ("operators", "(b) Operator types"))
    for ax, (measure, title) in zip(axes, measures, strict=True):
        for (category, group), color, marker, linestyle in zip(
            groups.items(), colors, markers, linestyles, strict=True
        ):
            bins = group[measure]
            positions = np.arange(len(bins))
            accuracy = [cell["ca"] for cell in bins]
            ax.plot(positions, accuracy, label=category, color=color, marker=marker,
                    linestyle=linestyle, markersize=3.0, linewidth=1.1, markeredgecolor="white",
                    markeredgewidth=.35, clip_on=False)

        ax.set_xticks(positions, [label_range(cell["range"]) for cell in bins])
        ax.set_xlim(-.25, positions[-1] + .25)
        percent_axis(ax, 83)
        ax.set_yticks([0, 20, 40, 60, 80])
        panel(ax, title)

    axes[0].set_ylabel("CA (%)")
    handles, _ = axes[0].get_legend_handles_labels()
    top_legend(fig, row_ordered_handles(handles, 2), ncol=2)
    return fig


def optimization_opportunity_radars(data):
    styles = {
        "Proprietary LLMs": (NAVY, "o", "-"),
        "100B-scale LLMs": ("#007c67", "D", "-."),
        "10B-scale LLMs": (BLUE, ">", "-"),
        "1B-scale LLMs": ("#646464", "v", ":"),
        "Fine-tuned LLMs": ("#bd8528", "^", "-"),
        "General-purpose Agents": (METHOD_COLORS["Codex"], "D", "--"),
    }
    codes = [opportunity["code"] for opportunity in data["opportunities"]]
    pooled = data["optimization_by_category"]
    angles = np.linspace(0, 2 * np.pi, len(codes), endpoint=False)
    closed = np.r_[angles, angles[0]]
    fig, axes = plt.subplots(1, 2, figsize=(COLUMN, 2.33), subplot_kw={"projection": "polar"})
    fig.subplots_adjust(left=.08, right=.92, bottom=.17, top=.71, wspace=.42)
    panels = [("osr", "(a) OSR (%)"), ("ror", "(b) ROR (%)")]
    for ax, (metric, title) in zip(axes, panels, strict=True):
        ax.text(.5, -.22, title, ha="center", va="top", transform=ax.transAxes, fontsize=8)
        ax.set_theta_offset(np.pi / 2)
        ax.set_theta_direction(-1)
        ax.set_xticks(angles, codes)
        ax.tick_params(axis="x", pad=0, labelsize=7.2)
        ax.set_ylim(0, 100)
        radii = [25, 50, 75, 100]
        ax.set_yticks(radii, labels=[])
        ax.grid(color="#dce2e3", linestyle="-", linewidth=.6)
        ax.spines["polar"].set(color="#c7cfd0", linewidth=.65)
        for category, cells in pooled.items():
            color, marker, linestyle = styles[category]
            values = [cells[code][metric] for code in codes]
            ax.plot(closed, [*values, values[0]], label=category, color=color, marker=marker,
                    linestyle=linestyle, linewidth=.7, markersize=1.8, alpha=.94, clip_on=False,
                    markerfacecolor="white", markeredgewidth=.55,
                    markevery=slice(0, len(codes)))
    handles, _ = axes[0].get_legend_handles_labels()
    top_legend(fig, row_ordered_handles(handles, 2), ncol=2)
    return fig


def outcome_distribution_by_category(data):
    distributions = data["outcomes_by_category"]
    modes = ("construction", "optimization")
    fig, axes = plt.subplots(2, 1, figsize=(COLUMN, 5.29), sharex=True, layout="constrained",
                             height_ratios=[len(distributions[mode]) for mode in modes])
    styles = {
        "execution_failure": ("Execution Failure", RED, CROSS_HATCH, "white"),
        "incorrect_result": ("Incorrect Result", SALMON, FORWARD_HATCH, INK),
        "ineffective_optimization": ("Ineffective Optimization", NAVY, BACKWARD_HATCH, "white"),
        "missing_timing": ("Missing Timing", SLATE, DOT_HATCH, INK),
        "success": ("Success", MUTED_GREEN, "", INK),
    }
    visible = set()
    segments = []
    for i, (ax, mode) in enumerate(zip(axes, modes, strict=True)):
        groups = distributions[mode]
        labels = [name.replace(" Agents", "\nAgents") for name in groups]
        for y, group in enumerate(groups.values()):
            left = 0
            for key, outcome in group["outcomes"].items():
                value = outcome["rate"]
                if not value:
                    continue
                visible.add(key)
                _, color, hatch, ink = styles[key]
                bars = ax.barh(y, value, left=left, height=.70, color=color, hatch=hatch,
                               edgecolor=hatch_ink(color, hatch), linewidth=.4, zorder=2)
                segments.append((ax, bars[0], f"{value:.1f}%", ink))
                left += value
        ax.set_yticks(range(len(labels)), labels)
        ax.set(ylim=(len(labels) - .20, -.48), xlim=(0, 100), xticks=[0, 25, 50, 75, 100])
        ax.xaxis.set_major_formatter(mpl.ticker.PercentFormatter(100, decimals=0))
        ax.tick_params(axis="y", length=0)
        ax.grid(axis="x")
        ax.set_axisbelow(True)
        panel(ax, f"({chr(97 + i)}) {mode.title()}")
    keys = [(label, color, hatch) for key, (label, color, hatch, _) in styles.items() if key in visible]
    top_legend(fig, row_ordered_handles(swatches(keys), 2), ncol=2)
    axes[-1].set_xlabel("Evaluation outcomes (%)")
    # Measure the printed bars after the shared legend and axes have been laid out.
    fig.canvas.draw()
    font = FontProperties(weight="bold")
    for ax, bar_segment, label, ink in segments:
        box = bar_segment.get_window_extent().transformed(fig.dpi_scale_trans.inverted())
        width, height = box.width * 72, box.height * 72
        x = bar_segment.get_x() + bar_segment.get_width() / 2
        y = bar_segment.get_y() + bar_segment.get_height() / 2
        glyphs = TextPath((0, 0), label, size=1, prop=font).get_extents()
        for size, angle in ((7.2, 0), (7.2, 90), (6.6, 0), (6.6, 90), (6.0, 90)):
            w, h = (glyphs.width, glyphs.height) if angle == 0 else (glyphs.height, glyphs.width)
            if size * w + .7 <= width and size * h + .7 <= height:
                ax.text(x, y, label, color=ink, ha="center", va="center", rotation=angle,
                        fontsize=size, fontweight="bold", in_layout=False)
                break
        else:
            ax.annotate(label, (x, y + .35), xytext=(np.clip(x, 6, 94), y + .50),
                        ha="center", va="center", fontsize=7.2, in_layout=False,
                        arrowprops=dict(arrowstyle="-", lw=.55, color=INK, shrinkA=0, shrinkB=0))
    return fig


def pooled_graph_similarity_violins(data):
    fig, axes = plt.subplots(1, 2, figsize=(COLUMN, 1.88), sharey=True, layout="constrained")
    outcomes = ("correct", "incorrect")
    styles = [("#57c4ad", ""), ("#f4b098", FORWARD_HATCH)]
    positions = [1, 2]
    for j, (ax, topology) in enumerate(zip(axes, ("chain", "dag"), strict=True)):
        scores = data["wgf1_by_outcome"][topology]
        distributions = [scores[outcome]["values"] for outcome in outcomes]
        violins = ax.violinplot(distributions, positions=positions, widths=.78, points=160,
                               showextrema=False)
        for body, (color, hatch) in zip(violins["bodies"], styles, strict=True):
            body.set(facecolor=color, edgecolor=INK, hatch=hatch, linewidth=.55, alpha=.78)
        ax.boxplot(distributions, positions=positions, widths=.17, patch_artist=True,
                   manage_ticks=False, showfliers=False, medianprops={"color": INK, "linewidth": 1.3},
                   boxprops={"facecolor": "white", "edgecolor": INK})
        for position, outcome in zip(positions, outcomes, strict=True):
            median = scores[outcome]["median"]
            ax.annotate(f"{median:.2f}", (position, median), xytext=(3, 0),
                        textcoords="offset points", ha="left", va="center", fontsize=7.5,
                        fontweight="bold", bbox=dict(facecolor="white", edgecolor="none", alpha=.92, pad=.65))
        ax.set_xticks(positions, [name.title() for name in outcomes])
        ax.set(xlim=(.5, 2.5), ylim=(0, 1), yticks=np.linspace(0, 1, 6))
        ax.grid(axis="y")
        ax.set_axisbelow(True)
        panel(ax, f"({chr(97 + j)}) {TOPOLOGY_LABELS[topology]}")
    axes[0].set_ylabel("WGF1")
    return fig


FIGURES = {
    "07-agent-construction-performance-and-total-tokens": agent_construction_performance_and_total_tokens,
    "08-total-token-tradeoff": total_token_tradeoff,
    "09-agent-optimization-performance-and-stacked-tokens": agent_optimization_performance_and_stacked_tokens,
    "10-eac-construction-accuracy": eac_construction_accuracy,
    "11-eac-top5-speedup-cdf": eac_top5_speedup_cdf,
    "12-construction-structure-gains": construction_structure_gains,
    "13-construction-complexity-by-method": construction_complexity_by_method,
    "14-optimization-opportunity-radars": optimization_opportunity_radars,
    "15-outcome-distribution-by-category": outcome_distribution_by_category,
    "16-pooled-graph-similarity-violins": pooled_graph_similarity_violins,
}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=EXPERIMENTS)
    parser.add_argument("--output-dir", type=Path, default=Path("figures/pdf/ETLFlowBench/Experiments"))
    args = parser.parse_args()
    data = summarize(args.data_dir)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with mpl.rc_context({**STYLE, "font.size": 7.5, "axes.labelsize": 8,
                         "legend.fontsize": 7.2, "xtick.labelsize": 7.2, "ytick.labelsize": 7.2,
                         "axes.labelpad": 2, "xtick.major.pad": 2, "ytick.major.pad": 2,
                         "xtick.major.size": 2, "ytick.major.size": 2,
                         "figure.constrained_layout.w_pad": .035,
                         "figure.constrained_layout.h_pad": .045}):
        for filename, draw in FIGURES.items():
            fig = draw(data)
            path = args.output_dir / f"{filename}.pdf"
            fig.savefig(path)
            plt.close(fig)
            print(path)

if __name__ == "__main__":
    main()
