"""One non-blocking delay queue per outgoing UDP path."""
from dataclasses import dataclass
import heapq
import itertools
import random
import select
import socket
import time
import threading

from .wire import Packet, checked_number


@dataclass(frozen=True)
class Impairment:
    loss: float = 0
    corrupt: float = 0
    delay_ms: float = 0
    reorder: float = 0

    @classmethod
    def parse(cls, loss, corrupt, delay, reorder):
        return cls(checked_number(loss, probability=True),
                   checked_number(corrupt, probability=True),
                   checked_number(delay), checked_number(reorder, probability=True))

    @property
    def delay(self):
        return self.delay_ms / 1000


class Faults:
    """Key randomness by (seed, segment, attempt), independent of send order."""
    def __init__(self, settings, seed, plan=None):
        self.settings = settings
        self.seed = seed
        self.plan = plan  # An explicit first-transmission-only laboratory scenario.
        self.manual_lock = threading.Lock()
        self.manual = {}
        self.next_fault = None
        self.blackout_until = 0.0
        self.spike_until = 0.0
        self.spike_delay = 0.0
        self.last_attempt = {}

    def inject(self, action, seq=None, duration=0, delay=0):
        with self.manual_lock:
            if action in ('loss', 'corrupt'):
                if seq is None:
                    self.next_fault = action
                    return 'Armed for next DATA attempt'
                attempt = self.last_attempt.get(seq, 0) + 1
                self.manual[(seq, attempt)] = action
                return f'Armed for DATA #{seq}, attempt {attempt}'
            if action == 'blackout':
                self.blackout_until = time.monotonic() + duration
            elif action == 'spike':
                self.spike_until = time.monotonic() + duration
                self.spike_delay = delay
            elif action == 'restore':
                self.manual.clear(); self.next_fault = None
                self.blackout_until = self.spike_until = 0.0
            else:
                raise ValueError('Unknown fault action')
            return action


    def apply(self, data, seq, attempt, emit):
        rng = random.Random(f"{self.seed}/{seq}/{attempt}")
        p = self.settings
        if self.plan is None:
            drop = rng.random() < p.loss
            corrupt = rng.random() < p.corrupt
            reorder = rng.random() < p.reorder
        else:
            action = self.plan.get(seq) if attempt == 1 else None
            drop, corrupt, reorder = action == "loss", action == "corrupt", action == "reorder"
        with self.manual_lock:
            self.last_attempt[seq] = attempt
            forced = self.manual.pop((seq, attempt), None)
            if forced is None and self.next_fault is not None:
                forced, self.next_fault = self.next_fault, None
            now = time.monotonic()
            if now < self.blackout_until:
                forced = 'loss'
            spike = self.spike_delay if now < self.spike_until else 0.0
        if forced:
            drop, corrupt, reorder = forced == 'loss', forced == 'corrupt', False
            emit('GOD_MODE', f'Manual {forced} applied to DATA #{seq}, attempt {attempt}', seq)
        if spike and not drop:
            emit('GOD_MODE', f'Extra delay {spike*1000:.0f} ms on DATA #{seq}', seq)
        if drop:
            emit("LOSS", f"Seq #{seq} dropped by channel", seq)
            return None, 0.0
        if corrupt:
            changed = bytearray(data)
            bit = rng.randrange(len(changed) * 8)
            changed[bit // 8] ^= 1 << (bit % 8)
            data = bytes(changed)
            emit("CORRUPT", f"Seq #{seq} bit flipped by channel after checksum", seq)
        extra = 0.0
        if reorder:
            # A following segment may overtake this one. The last is always released.
            extra = min(0.060, max(0.009, p.delay * 0.65))
            emit("REORDER", f"Seq #{seq} held for an extra {extra * 1000:.1f} ms", seq)
        return data, extra + spike


class Outbox:
    def __init__(self, sock):
        self.sock = sock
        self.heap = []
        self.order = itertools.count()
        self.capture = None

    def transmit(self, data, peer):
        self.sock.sendto(data, peer)
        if self.capture:
            self.capture(data, self.sock.getsockname(), peer)

    def put(self, data, peer, delay=0):
        if delay <= 0:
            self.transmit(data, peer)
        else:
            heapq.heappush(self.heap, (time.monotonic() + delay, next(self.order), data, peer))

    def flush(self):
        now = time.monotonic()
        while self.heap and self.heap[0][0] <= now:
            _, _, data, peer = heapq.heappop(self.heap)
            self.transmit(data, peer)

    @property
    def deadline(self):
        return self.heap[0][0] if self.heap else float("inf")


def udp_socket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    for opt in (socket.SO_SNDBUF, socket.SO_RCVBUF):
        sock.setsockopt(socket.SOL_SOCKET, opt, 1 << 20)
    # Windows may otherwise surface ICMP port-unreachable on the next recvfrom.
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except OSError:
            pass
    sock.setblocking(False)
    return sock


class Link:
    """Sender endpoint. Only SYN-ACK uses a local reverse delay before META."""
    def __init__(self, target, faults, emit, observe=None, cancel=None):
        self.sock = udp_socket()
        bind_host = "127.0.0.1"
        try:
            peer_host = target[0]
            if peer_host not in ("127.0.0.1", "localhost", "::1"):
                bind_host = "0.0.0.0"
        except Exception:
            pass
        self.sock.bind((bind_host, 0))
        self.peer = target
        self.out = Outbox(self.sock)
        self.faults = faults
        self.delay = faults.settings.delay
        self.emit = emit
        self.observe = observe
        self.cancel = cancel

    def check_cancel(self):
        if self.cancel and self.cancel():
            raise ValueError("lab experiment cancelled")

    def control(self, packet):
        self.check_cancel()
        if self.observe:
            self.observe("CONTROL_TX", packet, None, None, self.delay)
        self.out.put(packet.encode(), self.peer, self.delay)

    def data(self, packet, seq, attempt):
        self.check_cancel()
        before = packet.encode()
        data, extra = self.faults.apply(before, seq, attempt, self.emit)
        if getattr(self, "capture_fault", None):
            self.capture_fault(before, data, seq, attempt)
        if self.observe:
            self.observe("DROP" if data is None else "CORRUPTED_TX" if data != packet.encode() else "DATA_TX", packet, seq, attempt, self.delay + extra)
        if data is not None:
            self.out.put(data, self.peer, self.delay + extra)

    def receive(self, deadline):
        while True:
            self.check_cancel()
            self.out.flush()
            now = time.monotonic()
            # A zero timeout still polls UDP when a protocol timer is already due.
            timeout = max(0.0, min(deadline - now, self.out.deadline - now, 0.20))
            if select.select([self.sock], [], [], timeout)[0]:
                try:
                    data, source = self.sock.recvfrom(65535)
                    if source == self.peer:
                        packet = Packet.decode(data)
                        if self.observe:
                            self.observe("RX", packet, None, None, 0)
                        return packet
                except (BlockingIOError, ConnectionRefusedError, ConnectionResetError, ValueError):
                    pass
            if time.monotonic() >= deadline:
                return None

    def flush_all(self):
        while self.out.heap:
            self.check_cancel()
            self.out.flush()
            if self.out.heap:
                time.sleep(max(0, min(0.010, self.out.deadline - time.monotonic())))
