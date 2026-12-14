"""Typed result output, sampled protocol state and an offline browser dashboard."""
from dataclasses import dataclass
from pathlib import Path
import json
import os
import tempfile
import time
import webbrowser

TEMPLATE = Path(__file__).with_name("dashboard.html")


@dataclass
class Metrics:
    mode: str = "-"
    name: str = "-"
    size: int | None = None
    status: str = "INVALID_INPUT"
    attempts: int = 0
    retransmissions: int = 0
    fast: int = 0
    timeouts: int = 0
    sent_bytes: int = 0
    received: int | None = None
    seconds: float | None = None
    est: float | None = None
    rto: float | None = None
    integrity: str = "-"

    def rates(self):
        if self.received is None or not self.seconds or self.seconds <= 0:
            return None
        return self.sent_bytes / 1024 / self.seconds, self.received / 1024 / self.seconds

    def block(self):
        valid = self.status != "INVALID_INPUT"
        file = self.name if self.size is None else f"{self.name} ({self.size} bytes)"
        packets = (f"{self.attempts} (Retransmissions: {self.retransmissions}, "
                   f"FastRtx: {self.fast}, Timeouts: {self.timeouts})") if valid else "-"
        seconds = "-" if self.seconds is None else f"{self.seconds:.4f} s"
        rates = self.rates()
        rate = "- | Goodput: -" if rates is None else f"{rates[0]:.2f} KiB/s | Goodput: {rates[1]:.2f} KiB/s"
        est = "-" if self.est is None else f"{self.est * 1000:.2f} ms"
        rto = "-" if self.rto is None else f"{self.rto * 1000:.2f} ms"
        lines = (("Mode", self.mode), ("Status", self.status), ("File", file),
                 ("Packets Sent", packets), ("Completion Time", seconds),
                 ("Throughput", rate), ("Final EstRTT", f"{est} | Final RTO: {rto}"),
                 ("Integrity", self.integrity))
        return "\n".join(f"{key:<16}: {value}" for key, value in lines)


class Trace:
    def __init__(self, name, size, mode, cc, seed, live=None):
        self.meta = dict(name=name, size=size, mode=mode, cc=cc, seed=str(seed), status="Connecting")
        self.start = None
        self.points = []  # seconds, cwnd, ssthresh, rwnd, attempted bytes, confirmed bytes, phase
        self.events = []  # seconds, kind, message, relative sequence number
        self.live = live
        self.last_write = 0
        self.publish(True)

    def elapsed(self):
        return time.monotonic() - self.start if self.start is not None else 0

    def point(self, cwnd, threshold, free, sent, confirmed, phase, at=None):
        t = self.elapsed() if at is None else at
        self.points.append([round(t, 6), round(cwnd, 2), threshold, free, sent, confirmed, phase])
        self.publish()

    def event(self, kind, message, seq=None):
        self.events.append([round(self.elapsed(), 6), kind, message, seq])
        self.publish()

    def data(self, compact=False):
        pts, events = self.points, self.events
        if compact and len(pts) > 1200:
            step = (len(pts) + 1199) // 1200
            pts = pts[:-1:step] + pts[-1:]
        return dict(meta=self.meta, points=pts, events=events[-200:] if compact else events)

    def publish(self, force=False):
        now = time.monotonic()
        if self.live and (force or now - self.last_write >= 0.12):
            self.last_write = now
            self.live.update(self.data(compact=True))

    def finish(self, result):
        self.meta.update(status=result.status, integrity=result.integrity, received=result.received,
                         duration=result.seconds, retx=result.retransmissions, fast=result.fast,
                         timeouts=result.timeouts)
        self.publish(True)


def json_safe(obj):
    return json.dumps(obj, ensure_ascii=True, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")


def atomic_text(path, content):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, encoding="utf-8", newline="\n",
                                     prefix=".minitcp-view-", delete=False) as tmp:
        name = tmp.name
        try:
            tmp.write(content)
        except BaseException:
            tmp.close()
            Path(name).unlink(missing_ok=True)
            raise
    try:
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


class Dashboard:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.state = self.directory / "live_state.js"
        self.page = self.directory / "live_dashboard.html"
        self.warned = False

    def update(self, data):
        try:
            atomic_text(self.state, "window.miniTCPFeed(" + json_safe(data) + ");\n")
        except OSError as exc:
            if not self.warned:
                print(f"[DASHBOARD] Could not refresh the local view: {exc}", flush=True)
                self.warned = True

    def open(self, initial=None):
        self.directory.mkdir(parents=True, exist_ok=True)
        empty = dict(meta=dict(status="Waiting"), points=[], events=[])
        self.update(initial or empty)
        atomic_text(self.page, TEMPLATE.read_text(encoding="utf-8").replace("__CAPTURE__", "null"))
        if not os.environ.get("MINITCP_NO_BROWSER"):
            webbrowser.open(self.page.resolve().as_uri(), new=2)

    @staticmethod
    def replay(trace, output):
        if not trace or not trace.points:
            raise ValueError("send a file before exporting a replay")
        page = TEMPLATE.read_text(encoding="utf-8").replace("__CAPTURE__", json_safe(trace.data()))
        atomic_text(Path(output), page)
