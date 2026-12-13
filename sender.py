"""Run this in a second terminal. Type 'help' to see the interactive commands."""
import os
from pathlib import Path
import secrets
import shlex
import sys

from minitcp import charts
from minitcp.channel import Impairment
from minitcp.telemetry import Dashboard, Metrics
from minitcp.transfer import Transfer, open_source
from minitcp.wire import HOST, PORT, MASK, MODES, MSS, checked_number, chunk_count

HELP = """send <file> <raw|stop_and_wait|gbn|sr> <loss> <corrupt> <delay_ms> <reorder>
plot                             Save cwnd_plot.png for the last transfer
compare_cc <file> <loss> <delay_ms>    Compare Reno and Tahoe using Go-Back-N
compare_arq <file> <loss> <delay_ms>   Compare Go-Back-N and Selective Repeat
dashboard on | dashboard off     Enable or disable the local live charts
replay                           Export an interactive transfer_replay.html
demo                             Run a repeatable Reno loss-and-recovery transfer
flow <buffer_bytes> <read_ms> | flow default
seed <integer> | seed random
lab [file]                       Open Ultimate Network Lab (Ctrl+C to return)
help | exit
Put paths with spaces in double quotes. Probabilities range from 0 to 1."""


class Console:
    def __init__(self):
        self.peer = (HOST, int(os.environ.get("MINITCP_PORT", PORT)))
        if not 1 <= self.peer[1] <= 65535:
            raise ValueError("port must be between 1 and 65535")
        seed = os.environ.get("MINITCP_SEED")
        self.seed = None if seed is None else int(seed)
        self.flow = self.live = self.last = None

    def next_seed(self):
        return secrets.randbits(64) if self.seed is None else self.seed

    def send(self, path, mode, sim, seed, algorithm="reno", scenario=None):
        if mode not in MODES:
            raise ValueError("unknown transfer mode")
        with open_source(path) as source:
            case = scenario or os.environ.get("MINITCP_SCENARIO")
            plan = None
            if case == "recovery":
                plan = {96: "loss", chunk_count(source.size): "loss"}
            elif case == "gap":
                plan = {19: "loss"}
            elif case:
                raise ValueError("unknown test scenario")
            print(f"[CHANNEL] seed={seed}" + (f" explicit first-attempt faults={plan}" if plan is not None else ""))
            transfer = Transfer(source, mode, sim, self.peer, seed, algorithm=algorithm,
                                flow=self.flow, live=self.live, plan=plan,
                                log=lambda line: print(line, flush=True))
            metrics = transfer.run()
            print(metrics.block(), flush=True)
            self.last = transfer.trace
            return metrics

    def compare(self, words, cc):
        if len(words) != 4:
            raise ValueError("expected file, loss and one-way delay")
        sim = Impairment.parse(words[2], 0, words[3], 0)
        seed = self.next_seed()
        runs = ([("Reno", "gbn", "reno"), ("Tahoe", "gbn", "tahoe")] if cc else
                [("GBN", "gbn", "reno"), ("SR", "sr", "reno")])
        output, traces = [], []
        for label, mode, algorithm in runs:
            res = self.send(words[1], mode, sim, seed, algorithm)
            if res.status != "OK" or res.integrity != "MATCH":
                print("Comparison incomplete: both runs must finish with MATCH.")
                return
            output.append((label, res))
            traces.append(self.last)
        print(f"Comparison seed: {seed} | loss={sim.loss:g} | one-way delay={sim.delay_ms:g} ms")
        for label, result in output:
            print(f"{label:<5} -> Completion Time: {result.seconds:.4f} s | Goodput: "
                  f"{result.rates()[1]:.2f} KiB/s | Retransmissions: {result.retransmissions}")
        if cc:
            charts.compare(traces)
            print("Comparison chart saved to tahoe_vs_reno.png")

    def command(self, line):
        words = []
        try:
            # Non-POSIX splitting preserves backslashes in Windows paths.
            words = [w[1:-1] if len(w) > 1 and w[0] in ("'", '"') and w[-1] == w[0] else w
                     for w in shlex.split(line, posix=False)]
            cmd = words[0].lower() if words else ""
            if cmd == "send" and len(words) == 7:
                self.send(words[1], words[2], Impairment.parse(*words[3:]), self.next_seed())
            elif words == ["exit"]:
                print("Bye.")
                return False
            elif words == ["help"]:
                print(HELP)
            elif words == ["plot"]:
                charts.congestion(self.last)
                print("Congestion control chart saved to cwnd_plot.png")
            elif words == ["replay"]:
                Dashboard.replay(self.last, "transfer_replay.html")
                print("Interactive replay saved to transfer_replay.html")
            elif cmd == "lab" and len(words) in (1, 2):
                from minitcp.lab import serve
                serve(words[1] if len(words) == 2 else "sample.bin")
            elif words == ["demo"]:
                self.send("sample.bin", "gbn", Impairment(0.05, 0, 15, 0),
                          self.next_seed(), scenario="recovery")
            elif cmd in ("compare_cc", "compare_arq"):
                self.compare(words, cc=cmd == "compare_cc")
            elif words == ["dashboard", "on"]:
                dashboard = Dashboard(Path.cwd() / "dashboard")
                dashboard.open(self.last.data(compact=True) if self.last else None)
                self.live = dashboard
                print("Real-time dashboard enabled.")
                print(f"Open in browser: {dashboard.page.resolve()}")
            elif words == ["dashboard", "off"]:
                self.live = None
                print("Real-time dashboard disabled.")
            elif words == ["flow", "default"]:
                self.flow = None
                print("Receiver defaults restored.")
            elif cmd == "flow" and len(words) == 3:
                cap, read = int(words[1]), checked_number(words[2])
                if not MSS <= cap <= MASK:
                    raise ValueError(f"buffer must be between {MSS} and {MASK} bytes")
                self.flow = (cap, read)
                print(f"Requested receiver buffer: {cap} bytes | Application read interval: {read:g} ms")
            elif cmd == "seed" and len(words) == 2:
                self.seed = None if words[1] == "random" else int(words[1])
                print("Random seed per transfer." if self.seed is None else f"Channel seed set to {self.seed}.")
            else:
                raise ValueError("unknown command or incorrect argument count (type help)")
        except (ValueError, OSError, OverflowError) as exc:
            filename = words[1] if len(words) > 1 and words[0] in ("send", "compare_cc", "compare_arq") else "-"
            print(f"[INPUT] {exc}\n" + Metrics(name=filename).block())
        except ImportError as exc:
            print(f"[PLOT] {exc}. Install the chart dependency: python -m pip install -r requirements.txt")
        return True


def main():
    try:
        console = Console()
    except ValueError as exc:
        print(f"Sender could not start: {exc}")
        return 1
    print("Mini-TCP Sender ready.", flush=True)
    while True:
        try:
            line = input("Enter command: ")
            if not sys.stdin.isatty():
                print(line, flush=True)
            if not console.command(line):
                break
        except (EOFError, KeyboardInterrupt):
            print("\nBye.")
            break
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
