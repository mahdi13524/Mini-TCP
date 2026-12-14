"""PNG figures, generated offline from measurements of actual transfers."""
from pathlib import Path
from .wire import MSS

TEAL, ORANGE, NAVY, SLATE = "#007c70", "#ba6028", "#162e39", "#526974"


def canvas():
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    fig = Figure(figsize=(10.5, 5.3), dpi=140, facecolor="#f6f8f6")
    FigureCanvasAgg(fig)
    ax = fig.add_axes([0.09, 0.21, 0.87, 0.57], facecolor="white")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color("#c4d1cd")
    ax.grid(axis="y", color="#e0e7e4", linewidth=0.8)
    ax.tick_params(length=0, pad=7, colors=SLATE, labelsize=9)
    ax.set_xlabel("Elapsed data-transfer time (s)", color=SLATE, labelpad=7)
    ax.set_ylabel("Window (MSS)", color=SLATE)
    ax.margins(x=0.01, y=0.12)
    return fig, ax


def title(fig, heading, subtitle):
    fig.text(0.09, 0.89, heading, fontsize=20, weight="bold", color=NAVY)
    fig.text(0.09, 0.83, subtitle, fontsize=10, color=SLATE)


def save(fig, ax, path):
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.24), ncol=4, frameon=False, fontsize=9)
    fig.savefig(Path(path), facecolor=fig.get_facecolor())
    fig.clear()


def congestion(trace, path="cwnd_plot.png"):
    if trace is None or not trace.points:
        raise ValueError("send a file before using plot")
    fig, ax = canvas()
    mode = trace.meta["mode"]
    if mode not in ("gbn", "sr"):
        title(fig, "Congestion control", f"{trace.meta['name']}  /  {mode}")
        ax.set_axis_off()
        info = ("Raw UDP sends each segment once." if mode == "raw" else
                "Stop-and-wait permits one unacknowledged segment.")
        ax.text(0.5, 0.55, "Congestion control is inactive in this mode.",
                transform=ax.transAxes, ha="center", color=NAVY, fontsize=14)
        ax.text(0.5, 0.41, info, transform=ax.transAxes, ha="center", color=SLATE)
        fig.savefig(Path(path), facecolor=fig.get_facecolor())
        fig.clear()
        return
    p = trace.points
    xs = [row[0] for row in p]
    title(fig, "Congestion window", f"{trace.meta['name']}  /  {trace.meta['mode']}  /  "
          f"{trace.meta['cc'].title()}     |     1 MSS = {MSS} bytes")
    ax.step(xs, [row[1] / MSS for row in p], where="post", color=TEAL, lw=2, label="cwnd")
    ax.step(xs, [row[2] / MSS for row in p], where="post", color=SLATE, ls="--", lw=1.5,
            label="ssthresh")
    from bisect import bisect_left
    for kind, label, symbol, color in (("FAST_RTX", "3 duplicate ACKs", "D", ORANGE),
                                       ("TIMEOUT", "Timeout", "v", "#a2394c")):
        events = [e[0] for e in trace.events if e[1] == kind]
        if events:
            ys = [p[min(bisect_left(xs, t), len(p) - 1)][1] / MSS for t in events]
            ax.scatter(events, ys, marker=symbol, s=36, color=color, zorder=4, label=label)
    save(fig, ax, path)


def compare(traces, path="tahoe_vs_reno.png"):
    fig, ax = canvas()
    title(fig, "Tahoe and Reno", f"{traces[0].meta['name']}  /  Go-Back-N     |     "
          "Same seed and per-segment fault decisions")
    for tr, color, style in zip(traces, (TEAL, ORANGE), ("-", "--")):
        ax.step([p[0] for p in tr.points], [p[1] / MSS for p in tr.points],
                where="post", lw=1.9, color=color, ls=style, label=tr.meta["cc"].title())
    save(fig, ax, path)
