"""A sender session: connection, ARQ, timers, congestion control and teardown."""
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import secrets
import stat
import time

from .channel import Faults, Link
from .control import Congestion, Rtt
from .telemetry import Metrics, Trace
from .wire import (ACK, DATA, FIN, MASK, META, MSS, PROBE, REPORT, SACK, SYN, Packet,
                   checked_filename, chunk_count, chunk_size, decode_json, encode_json,
                   relative, wire)

CONTROL_TRIES = 5
STALL_LIMIT = 10


class ConnectionFailure(Exception):
    pass


@dataclass
class Source:
    name: str
    size: int
    digest: str
    stream: object


@contextmanager
def open_source(path):
    path = Path(path)
    checked_filename(path.name)
    if not path.is_file():
        raise ValueError("file not found or not a regular file")
    with path.open("rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or chunk_count(info.st_size) > MASK - 3:
            raise ValueError("unsupported file")
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(65536), b""):
            digest.update(block)
        size = stream.tell()
        if chunk_count(size) > MASK - 3:
            raise ValueError("file too large")
        stream.seek(0)
        yield Source(path.name, size, digest.hexdigest(), stream)


@dataclass
class Flight:
    payload: bytes
    attempts: int = 0
    sent: float = 0
    deadline: float = 0


class Transfer:
    def __init__(self, source, mode, settings, peer, seed, *, algorithm="reno",
                 plan=None, flow=None, live=None, log=print, observe=None, cancel=None, snapshot=None,
                 dup_thresh=3):
        self.source, self.mode, self.settings, self.flow = source, mode, settings, flow
        self.log = log
        self.snapshot = snapshot
        self.m = Metrics(mode=mode, status="CONNECTION_ERROR", name=source.name, size=source.size)
        # SR has independent deadlines for multiple outstanding packets. Allow
        # desktop scheduler / delayed-queue jitter beyond the simulated RTT.
        self.rtt = (Rtt(settings.delay, timer_floor=max(0.065, 2 * settings.delay + 0.080))
                    if mode == "sr" else Rtt(settings.delay))
        self.cc = Congestion(algorithm)
        self.trace = Trace(source.name, source.size, mode, algorithm, seed, live)
        self.link = Link(peer, Faults(settings, seed, plan), self.event, observe, cancel)
        self.client, self.server = secrets.randbits(32), None
        self.count = chunk_count(source.size)
        self.next = 1
        self.pending = {}  # Unacknowledged entries in original send order.
        self.inflight = self.confirmed = 0
        self.rwnd = 0
        self.timer = float("inf")
        self.duplicates = self.stalls = 0
        self.probe_due = 0
        self.last_response = time.monotonic()
        self.network_start = None
        self.dup_thresh = max(2, int(dup_thresh))

    def event(self, kind, detail, seq=None):
        self.log(f"[{kind}] {detail}")
        self.trace.event(kind, detail, seq)

    def point(self, at=None):
        phase = self.cc.phase if self.mode in ("gbn", "sr") else (
            "Stop-and-wait" if self.mode == "stop_and_wait" else "Raw UDP")
        self.trace.point(self.cc.cwnd, self.cc.threshold, self.rwnd,
                         self.m.sent_bytes, self.confirmed, phase, at)
        self.capture_state()

    def capture_state(self):
        if not self.snapshot:
            return
        now = time.monotonic()
        timers = {str(seq): round(max(0, (entry.deadline if self.mode == 'sr' else self.timer)-now)*1000, 2)
                  for seq, entry in self.pending.items() if self.mode == 'sr' or seq == next(iter(self.pending))}
        self.snapshot(dict(next_seq=self.next, base=min(self.pending, default=self.next),
                           pending=list(self.pending), timers=timers, cwnd=round(self.cc.cwnd,2) if self.mode in ('gbn','sr') else None,
                           ssthresh=self.cc.threshold if self.mode in ('gbn','sr') else None,
                           rwnd=self.rwnd, rto_ms=round(self.rtt.rto*1000,2) if self.mode!='raw' else None,
                           phase=self.cc.phase if self.mode in ('gbn','sr') else self.mode,
                           confirmed=self.confirmed, sent=self.m.attempts))

    def packet(self, flags, seq=1, payload=b""):
        return Packet(wire(self.client, seq), wire(self.server, 1), flags, payload=payload)

    def ctrl_timeout(self):
        return max(0.50, 2 * self.settings.delay + 0.18, self.rtt.rto)

    def next_packet(self, deadline):
        """Also acknowledge a repeated SYN-ACK after the third handshake leg."""
        while True:
            p = self.link.receive(deadline)
            if p is None:
                return None
            if (self.server is not None and p.flags == (SYN | ACK)
                    and p.seq == self.server and p.ack == wire(self.client, 1)):
                self.link.control(self.packet(ACK))
                continue
            return p

    def exchange(self, outgoing, accepts, label):
        for attempt in range(1, CONTROL_TRIES + 1):
            self.link.control(outgoing)
            end = time.monotonic() + self.ctrl_timeout()
            while time.monotonic() < end:
                p = self.next_packet(end)
                if p is None:
                    break
                if accepts(p):
                    return p
            self.m.timeouts += 1
            self.event("CONN", f"Sending {label} (attempt {attempt}/{CONTROL_TRIES})... TIMEOUT")
        raise ConnectionFailure(f"no response to {label}")

    def connect(self):
        first = self.exchange(Packet(self.client, 0, SYN),
                              lambda p: p.flags == (SYN | ACK) and not p.payload
                              and p.ack == wire(self.client, 1), "SYN")
        # The receiver learns the return delay from META. This first response is
        # delayed here only; all subsequent reverse delays run in the receiver.
        if self.settings.delay:
            time.sleep(self.settings.delay)
        self.server = first.seq
        self.link.control(self.packet(ACK))
        self.event("CONN", "SYN -> SYN-ACK -> ACK (ESTABLISHED)")
        meta = dict(name=self.source.name, size=self.source.size, mode=self.mode,
                    delay_ms=self.settings.delay_ms)
        if self.flow:
            meta.update(capacity=self.flow[0], read_ms=self.flow[1])
        answer = self.exchange(self.packet(META, payload=encode_json(meta)),
                               lambda p: self.from_server(p) and p.flags == (META | ACK)
                               and p.ack == wire(self.client, 1) and not p.payload, "META")
        self.rwnd = answer.window

    def from_server(self, p):
        return p.seq == wire(self.server, 1)

    def read_chunk(self):
        size = chunk_size(self.next, self.source.size)
        payload = self.source.stream.read(size)
        if len(payload) != size:
            raise ConnectionFailure("source file changed during transfer")
        return payload

    def send_data(self, seq, entry):
        entry.attempts += 1
        entry.sent = time.monotonic()
        entry.deadline = entry.sent + self.rtt.rto
        self.m.attempts += 1
        self.m.sent_bytes += len(entry.payload)
        if entry.attempts > 1:
            self.m.retransmissions += 1
        self.link.data(self.packet(DATA, seq, entry.payload), seq, entry.attempts)

    def raw(self):
        while self.next <= self.count:
            self.link.out.flush()
            self.send_data(self.next, Flight(self.read_chunk()))
            if self.next % 16 == 0:
                self.point()
                # Give the receiving process time to drain the local UDP receive queue.
                time.sleep(0.0004)
            self.next += 1
        self.link.flush_all()

    def fill_window(self):
        window = min(int(self.cc.cwnd), self.rwnd)
        slots = 1 if self.mode == "stop_and_wait" else int(self.cc.cwnd // MSS)
        while self.next <= self.count and len(self.pending) < slots:
            size = chunk_size(self.next, self.source.size)
            if self.inflight + size > window:
                break
            was_empty = not self.pending
            entry = self.pending[self.next] = Flight(self.read_chunk())
            self.inflight += size
            self.send_data(self.next, entry)
            if was_empty:
                self.timer = entry.deadline
            self.next += 1
        self.capture_state()

    def advertised(self, free):
        previous, self.rwnd = self.rwnd, free
        if previous and not free:
            self.event("FLOW", "Receiver advertised rwnd = 0 -> pausing data transmission")
            self.probe_due = time.monotonic() + self.probe_interval()
        elif not previous and free:
            self.event("FLOW", f"Receiver advertised rwnd = {free} -> resuming transmission")
            self.timer = time.monotonic() + self.rtt.rto if self.pending else float("inf")
            for entry in self.pending.values():
                entry.deadline = self.timer

    def probe_interval(self):
        return max(0.075, 2 * self.settings.delay + 0.025)

    def probe(self):
        now = time.monotonic()
        if now >= self.probe_due:
            if now - self.last_response > STALL_LIMIT * max(self.rtt.rto, self.probe_interval()):
                raise ConnectionFailure("receiver stopped answering window probes")
            self.event("FLOW", "Sending Zero Window Probe...")
            self.link.control(self.packet(PROBE))
            self.probe_due = now + self.probe_interval()

    def acked(self, ids):
        entries = [self.pending.pop(seq) for seq in ids]
        accepted = sum(len(x.payload) for x in entries)
        self.confirmed += accepted
        self.inflight -= accepted
        # A cumulative ACK covering any retransmission is ambiguous (Karn).
        if all(x.attempts == 1 for x in entries):
            self.rtt.observe(time.monotonic() - entries[-1].sent)
        if self.mode == "stop_and_wait" and entries[0].attempts > 1:
            self.event("ACK", f"Seq #{ids[0]} confirmed after retransmission", ids[0])
        if self.mode in ("gbn", "sr"):
            old = self.cc.phase
            self.cc.new_ack()
            if self.cc.phase != old:
                self.event("PHASE", self.cc.phase, ids[-1])
        self.duplicates = self.stalls = 0
        self.timer = time.monotonic() + self.rtt.rto if self.pending else float("inf")

    def duplicate_ack(self, seq):
        self.duplicates += 1
        if self.duplicates == self.dup_thresh:
            self.cc.loss(fast=True)
            self.m.fast += 1
            self.event("FAST_RTX", f"{self.dup_thresh} dup ACKs for Seq #{seq} -> [RETRANSMIT] Seq #{seq} "
                       f"(cwnd={self.cc.cwnd/MSS:.2f} MSS, ssthresh={self.cc.threshold/MSS:.2f} MSS)", seq)
            self.send_data(seq, self.pending[seq])
        elif self.duplicates > self.dup_thresh:
            self.cc.extra_duplicate()
        # A duplicate ACK never restarts the oldest-packet timer.

    def process_ack(self, p):
        if not self.from_server(p) or p.payload:
            return
        expected = (SACK | ACK) if self.mode == "sr" else ACK
        if p.flags not in (expected, PROBE | ACK):
            return
        now = time.monotonic()
        self.last_response = now
        self.advertised(p.window)
        if p.flags != (PROBE | ACK) and self.pending:
            seq = relative(p.ack, self.client)
            base = next(iter(self.pending))
            if self.mode == "sr":
                if seq in self.pending:
                    self.acked([seq])
            elif base < seq <= self.next:
                self.acked(list(range(base, seq)))
            elif self.mode == "gbn" and seq == base and self.rwnd:
                self.duplicate_ack(seq)
        self.point()

    def expired(self, now):
        if self.mode == "sr":
            overdue = [seq for seq, entry in self.pending.items() if entry.deadline <= now]
        elif now >= self.timer:
            overdue = list(self.pending)
        else:
            overdue = []
        if not overdue:
            return
        self.stalls += 1
        self.m.timeouts += len(overdue) if self.mode == "sr" else 1
        if self.stalls >= STALL_LIMIT or (self.mode == "sr"
                and any(self.pending[i].attempts >= STALL_LIMIT for i in overdue)):
            raise ConnectionFailure("data retry limit reached")
        if self.mode in ("gbn", "sr"):
            self.cc.loss()
        self.duplicates = 0
        if self.mode == "gbn":
            info = f"Window Seq #{overdue[0]}..#{overdue[-1]} (cwnd reset to 1 MSS)"
            self.event("TIMEOUT", f"Seq #{overdue[0]} -> [RETRANSMIT] {info}", overdue[0])
        for seq in overdue:
            if self.mode != "gbn":
                which = "Only Seq" if self.mode == "sr" else "Seq"
                self.event("TIMEOUT", f"Seq #{seq} (RTO = {self.rtt.rto*1000:.1f} ms) "
                           f"-> [RETRANSMIT] {which} #{seq}", seq)
            self.send_data(seq, self.pending[seq])
        self.timer = time.monotonic() + self.rtt.rto
        self.point()

    def reliable(self):
        while self.next <= self.count or self.pending:
            self.fill_window()
            if not self.rwnd or not self.pending:
                # A positive but sub-MSS remaining credit can also require a probe.
                self.probe()
                wake = self.probe_due
            else:
                wake = (min(p.deadline for p in self.pending.values())
                        if self.mode == "sr" else self.timer)
            p = self.next_packet(wake)
            if p is not None:
                self.process_ack(p)
            if self.rwnd and self.pending:
                # After a scheduler pause, several valid ACKs may already be
                # queued. Poll without waiting before declaring SR timeouts.
                # Keep the drain bounded so a stream of duplicates cannot
                # indefinitely postpone a genuine retransmission.
                if self.mode == "sr" and any(e.deadline <= time.monotonic()
                                             for e in self.pending.values()):
                    for _ in range(max(64, 2 * len(self.pending))):
                        queued = self.next_packet(time.monotonic())
                        if queued is None:
                            break
                        self.process_ack(queued)
                        if not self.pending or not self.rwnd:
                            break
                if self.rwnd and self.pending:
                    self.expired(time.monotonic())

    def teardown(self):
        fin = self.packet(FIN, self.count + 1)
        final_ack = Packet(wire(self.client, self.count + 2), wire(self.server, 2), ACK)
        peer_end = wire(self.client, self.count + 2)
        got_ack = got_fin = False
        report = None
        report_at = None
        for attempt in range(1, CONTROL_TRIES + 1):
            self.link.control(fin)
            deadline = time.monotonic() + self.ctrl_timeout()
            while time.monotonic() < deadline:
                p = self.next_packet(deadline)
                if p is None:
                    break
                if not self.from_server(p) or p.ack != peer_end:
                    continue
                if p.flags == ACK and not p.payload:
                    got_ack = True
                elif p.flags == REPORT and report is None:
                    candidate = decode_json(p.payload)
                    if (type(candidate.get("size")) is int and 0 <= candidate["size"] <= self.source.size
                            and isinstance(candidate.get("sha256"), str) and len(candidate["sha256"]) == 64):
                        report, report_at = candidate, time.monotonic()
                elif p.flags == FIN and not p.payload:
                    self.link.control(final_ack)
                    got_fin = True
                if got_ack and got_fin and report is not None:
                    break
            if got_ack and got_fin and report is not None:
                break
            self.m.timeouts += 1
            self.event("CONN", f"Sending FIN (attempt {attempt}/{CONTROL_TRIES})... TIMEOUT")
        else:
            raise ConnectionFailure("incomplete closing exchange or receiver report")

        self.m.seconds = max(1e-9, report_at - self.trace.start)
        self.m.received = report["size"]
        matched = report["size"] == self.source.size and report["sha256"] == self.source.digest
        self.m.integrity = "MATCH" if matched else "MISMATCH"
        self.confirmed = report["size"]
        self.point(at=self.m.seconds)
        quiet = 2 * self.rtt.rto
        deadline = time.monotonic() + quiet
        hard_limit = deadline + CONTROL_TRIES * quiet
        while time.monotonic() < deadline:
            p = self.next_packet(deadline)
            if (p and self.from_server(p) and p.flags == FIN and p.ack == peer_end
                    and not p.payload):
                self.link.control(final_ack)
                self.event("CONN", "Repeated FIN during TIME_WAIT -> ACK again")
                deadline = min(hard_limit, time.monotonic() + quiet)
        self.link.flush_all()
        self.log("[CONN] FIN -> ACK -> FIN -> ACK (TIME_WAIT -> CLOSED)")

    def run(self):
        self.network_start = time.monotonic()
        try:
            self.connect()
            self.trace.start = time.monotonic()
            self.trace.meta["status"] = "Transferring"
            self.point()
            if self.mode == "raw":
                self.raw()
            else:
                self.reliable()
            self.teardown()
            self.m.status = "OK"
        except (ConnectionFailure, OSError, ValueError) as exc:
            self.event("CONN", f"{exc} -> Aborted.")
            if self.m.seconds is None:
                self.m.seconds = time.monotonic() - (self.trace.start or self.network_start)
        finally:
            self.link.sock.close()
        if self.mode != "raw" and self.m.attempts:
            self.m.est, self.m.rto = self.rtt.est, self.rtt.rto
        self.trace.finish(self.m)
        return self.m
