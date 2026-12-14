"""Receiver protocol state, bounded flow buffer and atomic output files."""
from collections import deque
import hashlib
import os
from pathlib import Path
import secrets
import select
import struct
import tempfile
import time

from .channel import Outbox, udp_socket
from .wire import (ACK, DATA, FIN, MASK, META, MODES, MSS, PROBE, REPORT, SACK, SYN,
                   ChecksumError, Packet, checked_filename, checked_number, chunk_count,
                   chunk_size, decode_json, encode_json, relative, wire)


class Sink:
    """Accepted bytes move from the protocol buffer to the simulated application."""
    def __init__(self, directory, meta, capacity, read_period):
        self.name = checked_filename(meta["name"])
        self.mode, self.size = meta["mode"], meta["size"]
        if self.mode not in MODES or type(self.size) is not int or self.size < 0:
            raise ValueError("invalid transfer metadata")
        self.count = chunk_count(self.size)
        if self.count > MASK - 3:
            raise ValueError("file too large for the sequence space")
        self.capacity, self.read_period = capacity, read_period
        self.next = 1
        self.used = 0
        self.ready = deque()
        self.ahead = {}
        self.seen = set()  # Only raw mode needs a whole-file set.
        self.read_at = float("inf")
        self.path = directory / ("recv_" + self.name)
        self.file = tempfile.NamedTemporaryFile(mode="w+b", dir=directory, prefix=".minitcp-",
                                                suffix=".part", delete=False)
        self.spool = tempfile.TemporaryFile(dir=directory) if self.mode == "raw" else None

    @property
    def free(self):
        return self.capacity - self.used

    def accept(self, seq, payload, now, log):
        """Return (reply flags, relative ACK number), or None for raw/invalid data."""
        if not 1 <= seq <= self.count or len(payload) != chunk_size(seq, self.size):
            return None
        if self.mode == "raw":
            if seq not in self.seen:
                self.spool.seek((seq - 1) * MSS)
                self.spool.write(payload)
                self.seen.add(seq)
            return None

        sr = self.mode == "sr"
        if seq < self.next or (sr and seq in self.ahead):
            log(f"[DUPLICATE] Seq #{seq} already accepted -> ACK repeated")
            return (SACK | ACK, seq) if sr else (ACK, self.next)
        if not sr and seq != self.next:
            log(f"[OUT_OF_ORDER] Expected Seq #{self.next}, got #{seq} -> discarded, resent ACK #{self.next}")
            return ACK, self.next

        # Keep a slot for the first gap so the SR reorder buffer can never deadlock.
        reserve = chunk_size(self.next, self.size) if seq != self.next else 0
        if len(payload) + reserve > self.free:
            log(f"[FLOW] Seq #{seq} outside available receive window")
            return PROBE | ACK, self.next

        self.used += len(payload)
        if seq == self.next:
            self.ready.append(payload)
            self.next += 1
            while self.next in self.ahead:
                self.ready.append(self.ahead.pop(self.next))
                self.next += 1
        else:
            self.ahead[seq] = payload
            log(f"[BUFFER] Seq #{seq} held for #{self.next} -> individual ACK #{seq}")
        if self.ready:
            if self.read_at == float("inf"):
                self.read_at = now + self.read_period
            self.drain(now)
        return (SACK | ACK, seq) if sr else (ACK, self.next)

    def drain(self, now, force=False):
        if not force and now < self.read_at:
            return
        while self.ready:
            part = self.ready.popleft()
            self.file.write(part)
            self.used -= len(part)
        self.read_at = float("inf")

    def finish(self):
        if self.spool is not None:
            for seq in sorted(self.seen):
                self.spool.seek((seq - 1) * MSS)
                self.file.write(self.spool.read(chunk_size(seq, self.size)))
            self.spool.close()
        elif self.next != self.count + 1:
            raise ValueError("FIN before all reliable data arrived")
        self.drain(time.monotonic(), force=True)
        self.file.close()
        # Read the actual output back, then publish the very same file atomically.
        digest = hashlib.sha256()
        actual = 0
        with open(self.file.name, "rb") as saved:
            for block in iter(lambda: saved.read(65536), b""):
                actual += len(block)
                digest.update(block)
        os.replace(self.file.name, self.path)
        return {"size": actual, "sha256": digest.hexdigest()}

    def close(self):
        if self.spool is not None:
            self.spool.close()
        self.file.close()
        Path(self.file.name).unlink(missing_ok=True)


class Session:
    def __init__(self, client_isn, capacity, read_period):
        self.client = client_isn
        self.server = secrets.randbits(32)
        self.capacity, self.read_period = capacity, read_period
        self.state = "SYN_RECEIVED"
        self.delay = 0.0
        self.last_heard = time.monotonic()
        self.sink = None
        self.report = None
        self.fin_due = float("inf")
        self.fin_retries = 0

    def reply(self, flags, ack, payload=b"", seq=1):
        free = self.sink.free if self.sink is not None else self.capacity
        return Packet(wire(self.server, seq), wire(self.client, ack), flags, free, payload)

    def close(self):
        if self.sink is not None:
            self.sink.close()


class Receiver:
    def __init__(self, address, directory, capacity=64000, read_ms=0, log=print, observe=None, snapshot=None, gate=None):
        self.directory = Path(directory)
        self.capacity, self.read_period = capacity, read_ms / 1000
        self.log = log
        self.observe = observe
        self.snapshot = snapshot
        self.gate = gate
        self.sock = udp_socket()
        try:
            self.sock.bind(address)
        except OSError:
            self.sock.close()
            raise
        self.out = Outbox(self.sock)
        self.sessions = {}

    def send(self, session, peer, flags, ack, payload=b"", *, seq=1, delay=None):
        packet = session.reply(flags, ack, payload, seq)
        wait = session.delay if delay is None else delay
        self.out.put(packet.encode(), peer, wait)
        if self.observe:
            self.observe("RECEIVER_TX", packet, relative(packet.seq, session.server),
                         f"UDP reply to {peer[0]}:{peer[1]} · ACK #{relative(packet.ack, session.client)} · queued delay {wait*1000:.1f} ms")

    def close_reply(self, s, peer):
        end = s.sink.count + 2
        self.send(s, peer, ACK, end)
        self.send(s, peer, REPORT, end, s.report)
        self.send(s, peer, FIN, end)

    def receive(self, data, peer):
        if self.gate is not None and not self.gate():
            self.log("[GOD_MODE] Receiver paused: incoming UDP datagram discarded")
            return
        s = self.sessions.get(peer)
        try:
            p = Packet.decode(data)
        except ChecksumError:
            raw_seq, = struct.unpack_from("!I", data)
            label = relative(raw_seq, s.client) if s else raw_seq
            self.log(f"[CKSUM_ERR] Seq #{label} corrupted -> packet discarded.")
            if self.observe:
                self.observe("RECEIVER_REJECT", None, None, f"Checksum rejected at receiver; header sequence hint #{label} (not trusted)")
            return
        except ValueError:
            return
        if self.observe:
            self.observe("RECEIVER_RX", p, relative(p.seq, s.client) if s else None,
                         f"UDP datagram received from {peer[0]}:{peer[1]} · {len(p.payload)} payload bytes")
        now = time.monotonic()
        if p.flags == SYN and not p.payload and p.ack == 0:
            if s is None or s.client != p.seq:
                if s:
                    s.close()
                s = self.sessions[peer] = Session(p.seq, self.capacity, self.read_period)
            s.last_heard = now
            self.send(s, peer, SYN | ACK, 1, seq=0, delay=0)
            return
        if s is None:
            return
        seq = relative(p.seq, s.client)
        if (p.flags == ACK and not p.payload and s.report is not None
                and seq == s.sink.count + 2 and p.ack == wire(s.server, 2)):
            s.state = "CLOSED"
            s.fin_due = float("inf")
            s.last_heard = now
            return
        if p.ack != wire(s.server, 1):
            return
        s.last_heard = now
        if p.flags == ACK and not p.payload and seq == 1:
            if s.state == "SYN_RECEIVED":
                s.state = "ESTABLISHED"
            return
        if s.state == "SYN_RECEIVED":
            self.send(s, peer, SYN | ACK, 1, seq=0, delay=0)
            return
        if p.flags == META and seq == 1:
            if s.sink is None:
                meta = decode_json(p.payload)
                s.delay = checked_number(meta["delay_ms"]) / 1000
                capacity = meta.get("capacity", self.capacity)
                if type(capacity) is not int or not MSS <= capacity <= MASK:
                    raise ValueError("receive buffer must fit at least one MSS")
                period = checked_number(meta.get("read_ms", self.read_period * 1000)) / 1000
                s.sink = Sink(self.directory, meta, min(capacity, self.capacity),
                              max(self.read_period, period))
            self.send(s, peer, META | ACK, 1)
            return
        if s.sink is None:
            return
        if p.flags == FIN and not p.payload and seq == s.sink.count + 1:
            if s.report is None:
                if s.sink.mode != "raw" and s.sink.next != s.sink.count + 1:
                    self.send(s, peer, ACK, s.sink.next)
                    return
                result = s.sink.finish()
                s.report = encode_json(result)
                missing = s.sink.count - len(s.sink.seen) if s.sink.mode == "raw" else 0
                detail = f" - missing {missing} packets" if missing else ""
                self.log(f"Saved {s.sink.path.name} ({result['size']} bytes{detail}).")
            s.state = "LAST_ACK"
            self.close_reply(s, peer)
            s.fin_due = now + max(0.04, 2 * s.delay + 0.025)
            return
        if s.report is not None:
            return
        if p.flags == PROBE and not p.payload:
            s.sink.drain(now)
            self.send(s, peer, PROBE | ACK, s.sink.next)
        elif p.flags == DATA:
            sink = s.sink
            already = (seq in sink.seen if sink.mode == 'raw' else seq < sink.next or seq in sink.ahead) if self.snapshot else False
            answer = sink.accept(seq, p.payload, now, self.log)
            if self.snapshot:
                accepted = seq in sink.seen if sink.mode == 'raw' else seq < sink.next or seq in sink.ahead
                self.snapshot(dict(seq=seq, accepted=bool(accepted and not already), duplicate=bool(already),
                                   next_seq=sink.next if sink.mode!='raw' else None, buffered=sorted(sink.ahead),
                                   used=sink.used, rwnd=sink.free, ready=len(sink.ready)))
            if answer:
                self.send(s, peer, *answer)

    def service(self):
        now = time.monotonic()
        for peer, s in list(self.sessions.items()):
            idle_limit = max(30.0, 12 * s.delay + 5,
                             3 * s.sink.read_period + 5 if s.sink else 0)
            if now - s.last_heard > idle_limit:
                s.close()
                del self.sessions[peer]
                continue
            if s.sink is not None and s.report is None:
                s.sink.drain(now)
            if s.fin_due <= now:
                if s.fin_retries < 5:
                    self.send(s, peer, FIN, s.sink.count + 2)
                    s.fin_retries += 1
                    s.fin_due = now + max(0.04, 2 * s.delay + 0.025)
                else:
                    s.fin_due = float("inf")
        self.out.flush()

    def run(self, stop=None):
        self.log(f"Mini-TCP Receiver ready on port {self.sock.getsockname()[1]}.")
        while stop is None or not stop.is_set():
            self.service()
            deadline = min(self.out.deadline, time.monotonic() + 0.10)
            for s in self.sessions.values():
                deadline = min(deadline, s.fin_due)
                if s.sink and s.report is None:
                    deadline = min(deadline, s.sink.read_at)
            if select.select([self.sock], [], [], max(0, deadline - time.monotonic()))[0]:
                for _ in range(64):
                    try:
                        data, peer = self.sock.recvfrom(65535)
                    except (BlockingIOError, ConnectionResetError, ConnectionRefusedError):
                        break
                    try:
                        self.receive(data, peer)
                    except (KeyError, TypeError, ValueError, OSError) as exc:
                        self.log(f"[RECEIVER] Datagram or file rejected: {exc}")

    def close(self):
        for session in self.sessions.values():
            session.close()
        self.sock.close()
