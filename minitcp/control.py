"""Adaptive retransmission time and the educational Reno/Tahoe state machines."""
import math
from .wire import MSS

SLOW = "Slow start"
AVOID = "Congestion avoidance"
RECOVER = "Fast recovery"
TIMER_FLOOR = 0.065  # A scheduling margin for a Python process on a desktop OS.


class Rtt:
    def __init__(self, delay=0, *, timer_floor=TIMER_FLOOR):
        self.timer_floor = timer_floor
        self.est = self.dev = None
        self.rto = max(0.5, 2 * delay + 0.1)

    def observe(self, sample):
        if self.est is None:
            self.est, self.dev = sample, sample / 2
        else:
            old = self.est
            self.dev = 0.75 * self.dev + 0.25 * abs(sample - old)
            self.est = 0.875 * old + 0.125 * sample
        self.rto = max(self.timer_floor, self.est + 4 * self.dev)


class Congestion:
    def __init__(self, algorithm="reno"):
        self.algorithm = algorithm
        self.cwnd = float(MSS)
        self.threshold = 16 * MSS
        self.phase = SLOW

    def new_ack(self):
        if self.phase == RECOVER:
            self.cwnd = float(self.threshold)
            self.phase = AVOID
        elif self.cwnd < self.threshold:
            self.cwnd += MSS
            self.phase = AVOID if self.cwnd >= self.threshold else SLOW
        else:
            self.phase = AVOID
            self.cwnd += MSS * MSS / self.cwnd

    def loss(self, fast=False):
        self.threshold = max(MSS, math.floor(self.cwnd / 2))
        if fast and self.algorithm == "reno":
            self.cwnd = self.threshold + 3 * MSS
            self.phase = RECOVER
        else:
            self.cwnd = float(MSS)
            self.phase = SLOW

    def extra_duplicate(self):
        if self.phase == RECOVER:
            self.cwnd += MSS
