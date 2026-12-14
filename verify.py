"""Run the PDF acceptance suite on real, isolated UDP endpoints.

Re-run from VS Code: python verify.py
Outputs go in the verification/ subdirectory of the current working directory. No user files
named recv_... are touched. The included test_results.txt is an earlier capture.
"""
import hashlib
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parent
SAMPLE = ROOT / "sample.bin"
PYTHON = sys.executable


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def contains(text, *tokens):
    for token in tokens:
        check(token in text, f"Missing console evidence: {token}")


def metric(text, label):
    match = re.search(r"^" + re.escape(label) + r"\s*:\s*(.*)$", text, re.M)
    check(match is not None, "Missing metric: " + label)
    return match[1]


def counts(text):
    return tuple(map(int, re.fullmatch(
        r"(\d+) \(Retransmissions: (\d+), FastRtx: (\d+), Timeouts: (\d+)\)",
        metric(text, "Packets Sent")).groups()))


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class Lab:
    def __init__(self, workspace, evidence):
        self.cwd, self.evidence = workspace, evidence
        self.rxdir = workspace / "receiver_output"
        self.rxdir.mkdir()
        self.log = workspace / "receiver_log.txt"
        self.suite_log = evidence / "test_results.txt"
        self.bonus_log = evidence / "bonus_results.txt"
        self.env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8",
                        PYTHONDONTWRITEBYTECODE="1", MINITCP_NO_BROWSER="1", MINITCP_SEED="2026")
        for key in ("MINITCP_SCENARIO", "MINITCP_READ_MS", "MINITCP_BUFFER_BYTES"):
            self.env.pop(key, None)
        # Keep the demonstration's default port free, even if a student's receiver is running.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind(("127.0.0.1", 0))
            self.env["MINITCP_PORT"] = str(probe.getsockname()[1])
        self.process = None
        self.handle = None
        self.offset = 0
        self.passed = []

    def start(self):
        self.handle = self.log.open("ab", buffering=0)
        self.process = subprocess.Popen([PYTHON, "-u", str(ROOT / "receiver.py")], cwd=self.rxdir,
                                        env=self.env, stdout=self.handle, stderr=subprocess.STDOUT)
        start = time.monotonic()
        while "Receiver ready" not in self.log.read_bytes()[self.offset:].decode("utf-8"):
            if self.process.poll() is not None or time.monotonic() - start > 5:
                raise RuntimeError("Receiver failed to start: " + self.log.read_text(encoding="utf-8"))
            time.sleep(.02)

    def stop(self):
        if self.process:
            self.process.terminate()
            self.process.wait(timeout=5)
            self.handle.close()
            self.process = self.handle = None

    def capture(self, label, commands, *, bonus=False, scenario=None, live=False, timeout=150):
        env = self.env.copy()
        if scenario:
            env["MINITCP_SCENARIO"] = scenario
        logfile = self.bonus_log if bonus else self.suite_log
        print(f"Running {label}", flush=True)
        with subprocess.Popen([PYTHON, "-u", str(ROOT / "sender.py")], cwd=self.cwd, env=env,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, encoding="utf-8") as proc:
            seen_live = set()
            if live:
                # Poll the same atomic local feed the live browser charts consume.
                proc.stdin.write("\n".join(commands) + "\n")
                proc.stdin.close()
                proc.stdin = None
                end = time.monotonic() + timeout
                while proc.poll() is None and time.monotonic() < end:
                    feed = self.cwd / "dashboard" / "live_state.js"
                    if feed.exists():
                        content = feed.read_text(encoding="utf-8").strip()
                        data = json.loads(content.removeprefix("window.miniTCPFeed(").removesuffix(");"))
                        if data["meta"]["status"] == "Transferring" and data["points"]:
                            p = data["points"][-1]
                            seen_live.add((p[0], p[1], p[2], p[4]))
                    time.sleep(.035)
                stdout = proc.communicate(timeout=4)[0]
            else:
                try:
                    stdout = proc.communicate("\n".join(commands) + "\n", timeout=timeout)[0]
                except subprocess.TimeoutExpired:
                    proc.kill()
                    stdout = proc.communicate()[0]
                    raise TimeoutError(f"{label} exceeded {timeout}s\n{stdout[-2000:]}")
        data = self.log.read_bytes()
        rx = data[self.offset:].decode("utf-8")
        self.offset = len(data)
        with logfile.open("a", encoding="utf-8") as f:
            f.write(f"\n{'='*65}\n{label}\n{'='*65}\nSender console\n{stdout}\nReceiver console\n")
            f.write(rx if rx else "(no new receiver output)\n")
        check(proc.returncode == 0 and "Traceback" not in stdout + rx, "a console failed")
        if live:
            check(len(seen_live) >= 2, "expected changing measurements during the live transfer")
            with logfile.open("a", encoding="utf-8") as f:
                f.write(f"\nVerifier observed {len(seen_live)} distinct in-progress chart snapshots.\n")
        return stdout, rx

    def pass_case(self, case, *, bonus=False):
        print(f"PASS {case}", flush=True)
        self.passed.append(case)
        with (self.bonus_log if bonus else self.suite_log).open("a", encoding="utf-8") as f:
            f.write(f"\n[verified] PASS {case}\n")

    def match(self, stdout, name="sample.bin"):
        check(metric(stdout, "Status") == "OK" and metric(stdout, "Integrity") == "MATCH",
              "sender did not report a successful, intact transfer")
        check(digest(self.rxdir / ("recv_" + name)) == digest(self.cwd / name), "independent hash mismatch")

    def mandatory(self, selected=None):
        selected = selected or {f"T{i}" for i in range(1,11)}
        self.start()
        if "T1" in selected:
            out, rx = self.capture("T1 | Raw UDP, 10% loss", ["send sample.bin raw 0.1 0 0 0", "exit"])
            check(metric(out, "Status") == "OK" and metric(out, "Integrity") == "MISMATCH", "raw result")
            check(counts(out) == (512, 0, 0, 0), "raw must send exactly once")
            missing = set(map(int, re.findall(r"\[LOSS\] Seq #(\d+)", out)))
            data = (self.cwd / "sample.bin").read_bytes()
            wanted = b"".join(data[i:i+1000] for i in range(0, len(data), 1000) if i//1000+1 not in missing)
            check(bool(missing) and (self.rxdir / "recv_sample.bin").read_bytes() == wanted, "raw hole handling")
            transfer_rate, useful_rate = map(float, re.fullmatch(
                r"([0-9.]+) KiB/s \| Goodput: ([0-9.]+) KiB/s", metric(out, "Throughput")).groups())
            check(abs(useful_rate / transfer_rate - len(wanted) / len(data)) < 0.001,
                  "raw throughput and goodput must use the same measurement interval")
            contains(rx, "missing")
            self.pass_case("T1")

        tests = [
            ("T2", "gbn 0 0 0 0", ("SYN -> SYN-ACK -> ACK", "FIN -> ACK -> FIN -> ACK"), ()),
            ("T3", "stop_and_wait 0.1 0 10 0", ("[LOSS]", "[TIMEOUT]", "[RETRANSMIT]"), ()),
            ("T4", "stop_and_wait 0 0.1 10 0", ("[CORRUPT]", "[TIMEOUT]", "[RETRANSMIT]"), ("[CKSUM_ERR]",)),
            ("T5", "gbn 0.05 0 20 0", ("[LOSS]", "[RETRANSMIT]"), ()),
            ("T6", "gbn 0 0 10 0.1", ("[REORDER]",), ("[OUT_OF_ORDER]", "resent ACK")),
        ]
        for case, params, sender_marks, receiver_marks in tests:
            if case not in selected:
                continue
            s, r = self.capture(case, ["send sample.bin " + params, "exit"])
            self.match(s)
            contains(s, *sender_marks)
            contains(r, *receiver_marks)
            if case == "T2":
                check(counts(s) == (512, 0, 0, 0), "spurious retransmission in clean GBN")
            self.pass_case(case)

        if selected & {"T7", "T8"}:
            s, _ = self.capture("T7 + T8 | Scripted first attempts #96 and #512; all others pass",
                                ["send sample.bin gbn 0.05 0 15 0", "plot", "replay", "exit"],
                                scenario="recovery")
            self.match(s)
            check(counts(s)[2] > 0 and counts(s)[3] > 0, "missing fast recovery or timeout")
            contains(s, "[PHASE] Congestion avoidance", "[FAST_RTX] 3 dup ACKs", "[TIMEOUT] Seq #512")
            self.pass_case("T7")
            contains(s, "Congestion control chart saved to cwnd_plot.png")
            self.copy_png("cwnd_plot.png")
            replay = self.cwd / "transfer_replay.html"
            page = replay.read_text(encoding="utf-8")
            payload = json.loads(re.search(r"^const recording = (.*);$", page, re.M)[1])
            phases = {row[6] for row in payload["points"]}
            check({"Slow start","Congestion avoidance","Fast recovery"} <= phases, "missing Reno phase")
            end_loss = next(e[0] for e in payload["events"] if e[1] == "TIMEOUT" and e[3] == 512)
            check(any(p[0]>=end_loss and p[1] == 1000 for p in payload["points"]), "missing one-MSS reset")
            shutil.copy2(replay, self.evidence / replay.name)
            self.pass_case("T8")

        self.stop()
        if selected & {"T9", "T10"}:
            s, _ = self.capture("T9 + T10 | Receiver stopped; same sender prompt for all three commands",
                                ["send sample.bin gbn 0 0 0 0", "send missing.bin gbn 0 0 0 0", "exit"])
            contains(s, "CONNECTION_ERROR", "INVALID_INPUT", "Bye.")
            check(counts(s) == (0, 0, 0, 5), "connection retry bound")
            self.pass_case("T9")
            check(s.index("CONNECTION_ERROR") < s.index("INVALID_INPUT") < s.index("Bye."), "prompt recovery")
            self.pass_case("T10")

    def copy_png(self, name):
        png = self.cwd / name
        check(png.read_bytes().startswith(b"\x89PNG\r\n\x1a\n"), f"invalid {name}")
        shutil.copy2(png, self.evidence / name)

    def bonuses(self, selected=None):
        selected = selected or {f"B{i}" for i in range(1,5)}
        self.start()
        if "B1" in selected:
            out, _ = self.capture("B1 | 3,000-byte buffer; 190 ms application reads",
                                  ["flow 3000 190", "send short.bin gbn 0 0 10 0", "exit"], bonus=True)
            self.match(out, "short.bin")
            contains(out, "rwnd = 0", "Zero Window Probe", "resuming transmission")
            self.pass_case("B1", bonus=True)

        if "B2" in selected:
            out, rx = self.capture("B2 | Paired GBN/SR; first attempt of segment 19 lost",
                                   ["compare_arq sample.bin 0.05 20", "exit"], bonus=True, scenario="gap")
            contains(out, "GBN   ->", "SR    ->", "Goodput:", "[RETRANSMIT] Only Seq #19")
            contains(rx, "[BUFFER]", "individual ACK")
            check(out.count("Integrity       : MATCH") == 2, "both ARQ modes must match")
            check(re.search(r"SR +->.*Retransmissions: 1\b", out), "SR should only retransmit the single hole")
            self.match(out)
            self.pass_case("B2", bonus=True)

        if "B3" in selected:
            out, _ = self.capture("B3 | Reno vs Tahoe under paired random faults",
                                  ["compare_cc sample.bin 0.03 20", "exit"], bonus=True)
            contains(out, "Reno  ->", "Tahoe ->", "Comparison chart saved to tahoe_vs_reno.png")
            check(out.count("Integrity       : MATCH") == 2, "both CC modes must match")
            self.match(out)
            self.copy_png("tahoe_vs_reno.png")
            self.pass_case("B3", bonus=True)

        if "B4" in selected:
            out, _ = self.capture("B4 | Live dashboard during transfer",
                                  ["dashboard on", "send sample.bin gbn 0 0 15 0", "dashboard off", "exit"],
                                  bonus=True, live=True)
            self.match(out)
            contains(out, "Real-time dashboard enabled.", "Real-time dashboard disabled.")
            self.pass_case("B4", bonus=True)
        self.stop()


def main():
    parser = argparse.ArgumentParser(description='Official acceptance tests')
    ids = [f'T{i}' for i in range(1,11)] + [f'B{i}' for i in range(1,5)]
    parser.add_argument('--case', choices=ids, action='append')
    args = parser.parse_args()
    selected = set(args.case or ids)
    if selected & {'T7','T8'}: selected |= {'T7','T8'}
    if selected & {'T9','T10'}: selected |= {'T9','T10'}
    evidence = Path.cwd() / "verification"
    evidence.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="mini-tcp-lab-") as tmp:
        workspace = Path(tmp)
        shutil.copy2(SAMPLE, workspace / "sample.bin")
        (workspace / "short.bin").write_bytes(SAMPLE.read_bytes()[:23017])
        for name in ("test_results.txt","bonus_results.txt"):
            (evidence / name).write_text(
                "Mini-TCP over UDP | Actual process transcripts and independent checks\n"
                f"Python {sys.version.split()[0]} | platform {sys.platform} | file sample.bin: "
                f"{SAMPLE.stat().st_size} bytes\nSHA-256: {digest(SAMPLE)}\n"
                "The verifier uses an isolated local UDP port. Interactive default: 9000.\n"
                "Network timings and rates depend on the machine.\n", encoding="utf-8")
        lab = Lab(workspace, evidence)
        try:
            if any(x.startswith("T") for x in selected): lab.mandatory(selected)
            if any(x.startswith("B") for x in selected): lab.bonuses(selected)
        finally:
            lab.stop()
        print(f"PASS {len(lab.passed)}/{len(selected)} | Evidence: {evidence}", flush=True)


if __name__ == "__main__":
    main()
