"""Protocol regression tests beyond the handout's T1–T10 and B1–B4."""
import contextlib
import io
import hashlib
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from minitcp.channel import Faults, Impairment
from minitcp.control import AVOID, RECOVER, SLOW, Congestion, Rtt
from minitcp.server import Sink
from minitcp.transfer import Flight, Transfer, open_source
from minitcp.wire import (ACK, DATA, HEADER, MASK, META, MSS, PROBE, SACK, SYN, ChecksumError,
                          Packet, checksum, relative, wire)

ROOT = Path(__file__).resolve().parents[1]


class WireAndControlTests(unittest.TestCase):
    def test_checksum_vector_and_every_serialized_field(self):
        self.assertEqual(checksum(bytes.fromhex("0001 f203 f4f5 f6f7")), 0x220d)
        self.assertEqual(HEADER.size, 17)
        for body in (b"", b"X", b"XY", bytes(range(255))):
            packet = Packet(0xfffffffe, 12, DATA, 5555, body)
            original = packet.encode()
            self.assertEqual(Packet.decode(original), packet)
            for i in range(len(original)):
                corrupt = bytearray(original)
                corrupt[i] ^= 1 << (i % 8)
                with self.assertRaises(ChecksumError):
                    Packet.decode(bytes(corrupt))

    def test_relative_sequence_wrap(self):
        for seq in range(20):
            self.assertEqual(relative(wire(MASK-2, seq), MASK-2), seq)

    def test_jacobson_estimator_uses_previous_mean(self):
        r = Rtt()
        self.assertEqual(r.rto, .5)
        r.observe(.1)
        self.assertAlmostEqual(r.dev, .05)
        self.assertAlmostEqual(r.rto, .3)
        r.observe(.18)
        self.assertAlmostEqual(r.est, .11)
        self.assertAlmostEqual(r.dev, .0575)
        self.assertAlmostEqual(r.rto, .34)

    def test_reno_and_tahoe(self):
        for name in ("reno", "tahoe"):
            c = Congestion(name)
            self.assertEqual((c.cwnd, c.threshold, c.phase), (1000, 16000, SLOW))
            for _ in range(15):
                c.new_ack()
            self.assertEqual((c.cwnd, c.phase), (16000, AVOID))
            c.new_ack()
            self.assertEqual(c.cwnd, 16062.5)
            c.loss(fast=True)
            self.assertEqual(c.threshold, 8031)
            if name == "reno":
                self.assertEqual((c.cwnd, c.phase), (11031, RECOVER))
                c.extra_duplicate()
                self.assertEqual(c.cwnd, 12031)
                c.new_ack()
                self.assertEqual((c.cwnd, c.phase), (8031, AVOID))
            else:
                self.assertEqual((c.cwnd, c.phase), (1000, SLOW))
            c.loss()
            self.assertEqual(c.cwnd, MSS)
            self.assertEqual(c.phase, SLOW)

    def test_faults_reproducible_across_send_orders(self):
        f = Faults(Impairment(.15, .2, 10, .3), 73)
        seqs = [(n, a) for n in range(1, 100) for a in (1, 2)]
        def evaluate(order):
            return {key:f.apply(b"example", *key, lambda *args: None) for key in order}
        original = evaluate(seqs)
        random.Random(9).shuffle(seqs)
        self.assertEqual(original, evaluate(seqs))

    def test_probability_and_delay_input(self):
        for args in ((-1, 0, 1, 0), (0, 1.001, 1, 0), (0, 0, -1, 0), (0, 0, 1, float("nan")),
                     (0, 0, float("inf"), 0)):
            with self.assertRaises(ValueError):
                Impairment.parse(*args)
        self.assertEqual(Impairment.parse(1, 0, 0, 1), Impairment(1, 0, 0, 1))


class ConsoleTests(unittest.TestCase):
    def test_bad_sends_do_not_open_a_socket(self):
        from sender import Console
        from contextlib import redirect_stdout

        commands = [
            'send missing.bin gbn 0 0 0 0',
            'send sample.bin made_up_mode 0 0 0 0',
            'send sample.bin gbn 1.1 0 0 0',
            'send sample.bin gbn 0 nan 0 0',
            'send sample.bin gbn 0 0 -1 0',
            'send sample.bin gbn 0 0 0',
            'send "unfinished path',
        ]
        console = Console()
        with patch("socket.socket", side_effect=AssertionError("unexpected network access")):
            for command in commands:
                with self.subTest(command=command), redirect_stdout(io.StringIO()) as out:
                    self.assertTrue(console.command(command))
                    self.assertIn("INVALID_INPUT", out.getvalue())


class ReassemblyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.directory = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def sink(self, mode, size=3031, cap=3000):
        obj = Sink(self.directory, dict(name="file.bin", size=size, mode=mode), cap, 3)
        self.addCleanup(obj.close)
        return obj

    def test_sr_reserves_one_gap_and_releases_in_order(self):
        s = self.sink("sr")
        def put(n, size):
            return s.accept(n, bytes([n])*size, 0, lambda _:None)
        self.assertEqual(put(2, 1000), (SACK | ACK, 2))
        self.assertEqual(put(3, 1000), (SACK | ACK, 3))
        self.assertEqual(put(4, 31), (PROBE | ACK, 1))
        self.assertEqual(put(2, 1000), (SACK | ACK, 2))
        self.assertEqual(put(1, 1000), (SACK | ACK, 1))
        self.assertEqual(s.free, 0)
        s.drain(3)
        self.assertEqual(s.free, 3000)
        self.assertEqual(put(4, 31), (SACK | ACK, 4))
        s.finish()
        self.assertEqual(s.path.read_bytes(), b"\1"*1000+b"\2"*1000+b"\3"*1000+b"\4"*31)

    def test_raw_reorder_duplicate_and_missing_middle(self):
        s = self.sink("raw")
        for n, nbytes in [(4, 31), (1, 1000), (1, 1000), (3, 1000)]:
            s.accept(n, bytes([n])*nbytes, 0, lambda _:None)
        report = s.finish()
        expected = b"\1"*1000+b"\3"*1000+b"\4"*31
        self.assertEqual(report, dict(size=2031, sha256=hashlib.sha256(expected).hexdigest()))
        self.assertEqual(s.path.read_bytes(), expected)


class LoopbackTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.directory = Path(self.tmp.name)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            self.peer = sock.getsockname()
        self.rh = (self.directory/"rx.txt").open("wb")
        env = dict(os.environ, MINITCP_PORT=str(self.peer[1]), MINITCP_READ_MS="0",
                 MINITCP_BUFFER_BYTES="64000", PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8")
        self.rx = subprocess.Popen([sys.executable, "-u", str(ROOT/"receiver.py")], cwd=self.directory,
                                 env=env, stdout=self.rh, stderr=subprocess.STDOUT)
        end = time.monotonic()+4
        while b"Receiver ready" not in (self.directory/"rx.txt").read_bytes():
            if time.monotonic() > end:
                self.fail("receiver startup timed out")
            time.sleep(.015)
        self.messages = []

    def tearDown(self):
        if self.rx.poll() is None:
            self.rx.terminate()
        self.rx.wait(timeout=4)
        self.rh.close()
        self.tmp.cleanup()

    @contextlib.contextmanager
    def job(self, mode="gbn", size=8123, sim=None, **kwargs):
        path = self.directory/"فایل demo.bin"
        body = hashlib.shake_256(b"edge cases").digest(size)
        path.write_bytes(body)
        with open_source(path) as source:
            transfer = Transfer(source, mode, sim or Impairment(), self.peer, 34,
                              log=self.messages.append, **kwargs)
            yield transfer, body, self.directory/("recv_"+path.name)

    def test_empty_file_all_modes(self):
        for mode in ("raw", "stop_and_wait", "gbn", "sr"):
            with self.subTest(mode=mode), self.job(mode, size=0) as (t, _, out):
                m = t.run()
                self.assertEqual((m.status, m.integrity, m.attempts, m.received), ("OK", "MATCH", 0, 0))
                self.assertEqual(out.read_bytes(), b"")

    def test_sr_drains_already_queued_acks_before_retransmission(self):
        # Model a process descheduled past multiple individual deadlines:
        # all three ACKs are already available when it resumes.
        with self.job("sr", size=3000, sim=Impairment(0, 0, 20, 0)) as (t, _, _):
            t.server = 42
            t.next = 4
            t.rwnd = 64000
            t.inflight = 3000
            old = time.monotonic() - 0.2
            t.pending = {i: Flight(b"x" * 1000, 1, old, old + .065) for i in (1, 2, 3)}
            acks = [Packet(wire(t.server, 1), wire(t.client, i), SACK | ACK, window=64000)
                    for i in (1, 2, 3)]
            try:
                with patch.object(t, "next_packet", side_effect=acks + [None]):
                    t.reliable()
                self.assertEqual(t.m.retransmissions, 0)
                self.assertEqual(t.confirmed, 3000)
                self.assertEqual(t.pending, {})
            finally:
                t.link.sock.close()

    def test_sr_bounded_window_and_sequence_wrap(self):
        with self.job("sr", size=43017, sim=Impairment(0, 0, 2, .15), flow=(2500, 18)) as (t, body, out):
            t.client = MASK-5
            m = t.run()
            self.assertEqual(m.integrity, "MATCH")
            self.assertEqual(out.read_bytes(), body)
            self.assertGreater(m.received, 0)

    def test_raw_all_lost_and_delayed_last_chunk(self):
        with self.job("raw", size=1031, sim=Impairment(1, 0, 2, 0)) as (t, _, out):
            m = t.run()
            self.assertEqual((m.status, m.integrity, m.retransmissions, m.received), ("OK", "MISMATCH", 0, 0))
            self.assertEqual(out.read_bytes(), b"")
        with self.job("raw", size=1031, sim=Impairment(0, 0, 2, 0), plan={2:"reorder"}) as (t, body, out):
            self.assertEqual(t.run().integrity, "MATCH")
            self.assertEqual(out.read_bytes(), body)

    def test_karn_skips_retransmitted_only_segment(self):
        with self.job("stop_and_wait", size=411, plan={1:"corrupt"}) as (t, body, out):
            m = t.run()
            self.assertEqual((m.retransmissions, m.est, m.integrity), (1, None, "MATCH"))
            self.assertEqual(out.read_bytes(), body)

    def test_time_wait_answers_repeated_fin(self):
        with self.job(sim=Impairment(0, 0, 1, 0)) as (t, body, out):
            original = t.link.control
            dropped = False
            def drop_first_final_ack(p):
                nonlocal dropped
                if (not dropped and t.server is not None and p.flags == ACK
                        and p.ack == wire(t.server, 2)):
                    dropped = True
                    return
                original(p)
            with patch.object(t.link, "control", drop_first_final_ack):
                m = t.run()
            self.assertTrue(dropped)
            self.assertEqual(m.integrity, "MATCH")
            self.assertTrue(any("Repeated FIN during TIME_WAIT" in s for s in self.messages))
            self.assertEqual(out.read_bytes(), body)

    def test_repeated_setup_controls_are_idempotent(self):
        with self.job() as (t, body, out):
            original = t.link.control
            def duplicate(p):
                original(p)
                if p.flags in (SYN, META):
                    original(p)
            with patch.object(t.link, "control", duplicate):
                self.assertEqual(t.run().integrity, "MATCH")
            self.assertEqual(out.read_bytes(), body)
            self.assertEqual((self.directory/"rx.txt").read_text(encoding="utf-8").count("Saved "), 1)

    def test_lost_third_handshake_leg(self):
        with self.job() as (t, body, out):
            original = t.link.control
            dropped = False
            def send(p):
                nonlocal dropped
                if not dropped and p.flags == ACK:
                    dropped = True
                else:
                    original(p)
            with patch.object(t.link, "control", send):
                self.assertEqual(t.run().integrity, "MATCH")
            self.assertTrue(dropped)
            self.assertEqual(out.read_bytes(), body)

    def test_receiver_disappears_during_data(self):
        with self.job("gbn", size=32017) as (t, _, out):
            original = t.link.data
            def send(pkt, seq, attempt):
                if seq == 3 and attempt == 1:
                    self.rx.terminate()
                    self.rx.wait(timeout=3)
                original(pkt, seq, attempt)
            with patch.object(t.link, "data", send):
                m = t.run()
            self.assertEqual((m.status, m.integrity), ("CONNECTION_ERROR", "-"))
            self.assertGreater(m.timeouts, 0)
            self.assertFalse(out.exists())

    def test_total_data_loss_stops_at_retry_limit(self):
        with self.job(size=1000, sim=Impairment(loss=1)) as (t, _, out):
            m = t.run()
            self.assertEqual((m.status, m.attempts, m.timeouts), ("CONNECTION_ERROR", 10, 10))
            self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
