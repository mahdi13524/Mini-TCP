# Mini-TCP Ultimate V12 — Virtual Network OS

**University of Isfahan · Faculty of Computer Engineering**  
Computer Networks — Phase 2 · Fall 1405 (2026)  
Instructor: Dr. Ahmadreza Montazerolghaem

## Project team

| Name | Student ID | Assigned responsibility | Related modules |
|---|---|---|---|
| Mohammad Mahdi Hadidi | 4033613016 | Sender-side protocol, packet format and checksum, channel simulation, connection management, retransmission, RTT/RTO estimation and congestion control | `sender.py`, `minitcp/wire.py`, `minitcp/channel.py`, `minitcp/transfer.py`, `minitcp/control.py` |
| Mohammad Reza Khajouei | 4033613027 | Receiver-side protocol, file assembly and integrity verification, receive-window management, graphical interfaces, acceptance testing and documentation | `receiver.py`, `minitcp/server.py`, `minitcp/telemetry.py`, `minitcp/charts.py`, `minitcp/lab.py`, `minitcp/lab.html`, `verify.py`, `verify_ultimate.py`, `tests/` |

This table records the proposed division of responsibilities for the team to confirm against its actual contributions before submission. Both members should be prepared to explain the entire protocol and demonstrate the tests.

## Overview

Mini-TCP implements reliable file transfer on top of UDP datagram sockets. Two independent Python console programs communicate at `127.0.0.1:9000` by default. Reliability, connection establishment and termination, retransmission, flow control and congestion control are implemented in application code rather than delegated to TCP.

The package includes the 512,000-byte `sample.bin`, recorded acceptance-test outputs, charts and an interactive replay. The Ultimate edition additionally provides a bilingual browser laboratory powered by real UDP transfers. Its local HTTP interface serves only the UI and experiment controls; it does not carry the Mini-TCP file data.

## Requirements and installation

- Python 3.10 or later (the original project was tested with Python 3.12).
- Matplotlib 3.8 or later, below 4.0, for PNG charts and PDF report export.
- A modern browser for the optional graphical tools. No internet connection or Node.js is required at runtime.

Extract the ZIP and open the `MiniTCP-ULTIMATE-V12` folder in VS Code. Select a Python interpreter and run:

```powershell
python -m pip install -r requirements.txt
```

### Independent console programs

Terminal 1:

```powershell
python receiver.py
```

Expected startup message: `Mini-TCP Receiver ready on port 9000.`

Terminal 2:

```powershell
python sender.py
```

At `Enter command:`, enter:

```text
send sample.bin gbn 0 0 0 0
```

Expected result: `Status: OK`, `Integrity: MATCH`, and no retransmissions under normal loss-free conditions. The receiver writes `recv_sample.bin` in its working directory. A successful subsequent transfer of the same name replaces that output. Enter `exit` in Sender and press Ctrl+C in Receiver to close them. VS Code also includes a combined Receiver + Sender launch configuration.

### Browser laboratory

```powershell
python lab.py
```

Alternatively, double-click `START_LAB.bat`, or enter `lab` in the Sender console. Keep the lab process running and open the printed localhost HTTP URL if the browser does not open automatically. Do not open `minitcp/lab.html` directly from disk. Separate Receiver processes are not required for the laboratory: it starts isolated local UDP receivers automatically. The normal console receiver on port 9000 is independent of those experiments.

```powershell
python lab.py --port 8080
python lab.py --file "C:\My Files\test.bin"
```

The optional lab accepts files up to 2,000,000 bytes to bound trace size. This is not a new limit on the console `send` command. Lab output files are stored in isolated temporary directories, verified, and removed after the experiment. Use the independent console programs to retain the received file. The capture limit is 30,000 observations per lane; omitted observations are reported in the interface.

## Console commands

| Command | Purpose |
|---|---|
| `send <file> <mode> <loss> <corrupt> <delay_ms> <reorder>` | Transfer a file using `raw`, `stop_and_wait`, `gbn`, or `sr`. |
| `plot` | Save `cwnd_plot.png` for the latest transfer. |
| `compare_cc sample.bin 0.03 20` | Run Reno and Tahoe under matching fault conditions; save `tahoe_vs_reno.png`. |
| `compare_arq sample.bin 0.05 20` | Compare GBN and SR goodput and retransmissions under matching fault conditions. |
| `dashboard on` / `dashboard off` | Enable or disable live monitoring. |
| `demo` | Run a controlled GBN loss and recovery scenario. |
| `replay` | Export a standalone `transfer_replay.html`. |
| `flow 3000 190` / `flow default` | Configure receiver buffer capacity in bytes and reader interval in milliseconds, or reset defaults. |
| `seed <integer>` / `seed random` | Select a repeatable fault seed or random seeds. |
| `lab [file]` | Open the interactive laboratory; Ctrl+C returns to the console. |
| `help` / `exit` | List commands or exit cleanly with `Bye.` |

Probabilities must be in [0, 1]; delay is nonnegative, one-way, in milliseconds. Quote paths containing spaces, for example `send "C:\My Files\report.pdf" sr 0.02 0 10 0`.

## Architecture and packet format (M1–M3)

Every UDP datagram carries a 17-byte Mini-TCP header followed by its payload. The network-byte-order format is `!IIBIHH`.

| Field | Byte offset | Size (bytes) | Meaning |
|---|---:|---:|---|
| `seq_num` | 0 | 4 | 32-bit sequence number |
| `ack_num` | 4 | 4 | Next expected sequence for cumulative ACKs; individual segment identifier for SR ACKs |
| `flags` | 8 | 1 | Message type |
| `window` | 9 | 4 | Advertised receive window in bytes |
| `payload_len` | 13 | 2 | Payload length |
| `checksum` | 15 | 2 | 16-bit Internet checksum over header and payload |

Core flags: `SYN=0x01`, `ACK=0x02`, `FIN=0x04`, `DATA=0x08`. Extensions: `META=0x10`, `REPORT=0x20`, `PROBE=0x40`, `SACK=0x80`. `SACK|ACK` represents an individual educational SR acknowledgment; `PROBE|ACK` carries a window update.

The sender chooses a random initial sequence number (ISN). `SYN → SYN-ACK → ACK` establishes the connection. META messages negotiate the base filename, length, mode, return-path delay and optional flow-control settings. Normal SYN, ACK and FIN messages have zero payload. The first file segment uses ISN+1, the maximum segment size (MSS) is 1,000 bytes, and sequence numbers wrap in the 32-bit space. Console sequence numbers are relative to the beginning of the transfer.

The checksum is computed using one's-complement addition with the checksum field set to zero; an odd trailing byte is paired with zero. The receiver recalculates and compares the stored checksum (the packed header places that field at an odd offset). Corruption is injected after checksum generation.

The unreliable channel supports random loss, single-bit corruption, delay and reordering. Loss, corruption and reordering affect DATA attempts; delay applies once per direction. Independent scheduling queues prevent a delayed packet from blocking subsequent transmissions and release the final queued packet within a bounded time. The seed, segment number and attempt index determine repeatable fault decisions. The first SYN-ACK return delay is handled at the sender because metadata has not yet been negotiated.

After data transfer, FIN, ACK and REPORT messages provide the actual output length and SHA-256 digest. The sender acknowledges the receiver's FIN and remains in TIME_WAIT for two RTOs, acknowledging repeated FINs. The receiver remains available for another transfer. Retry limits prevent indefinite waiting and allow a return to the prompt with CONNECTION_ERROR.

## Transfer modes (M4–M5, B2)

| Mode | Behavior |
|---|---|
| Raw UDP | Each DATA segment is attempted once. Valid unique segments are written in sequence order without padding missing segments. The channel queue is drained before FIN. |
| Stop-and-Wait | One outstanding segment; timeout and retransmission recover loss or checksum errors. Duplicates are acknowledged again but written only once. |
| Go-Back-N | Multiple outstanding segments with one timer for the oldest unacknowledged segment. The receiver discards out-of-order DATA and repeats its cumulative ACK. Three duplicate ACKs trigger fast retransmit; timeout retransmits the previous outstanding window. |
| Selective Repeat | Bounded reorder buffer, individual ACKs and per-segment timers. Only expired segments are retransmitted. Buffer space is reserved for the earliest gap to avoid a reassembly stall. |

Empty files and short final segments are supported.

### RTT estimation and congestion control (M4, M6)

The initial RTO is normally 500 ms, adjusted for high configured path delay. The first RTT sample initializes EstRTT to the sample and DevRTT to half that value. Subsequent samples use:

```text
DevRTT = 0.75 * DevRTT + 0.25 * abs(SampleRTT - EstRTT_old)
EstRTT = 0.875 * EstRTT_old + 0.125 * SampleRTT
RTO    = max(65 ms, EstRTT + 4 * DevRTT)
```

The timer floor accommodates desktop scheduling jitter. Ambiguous RTT samples covering retransmitted data are excluded according to Karn's rule.

Reno starts at `cwnd = 1 MSS`, `ssthresh = 16 MSS`. Slow Start increases cwnd by one MSS per new ACK; Congestion Avoidance adds MSS²/cwnd per new ACK. Three duplicate ACKs set `ssthresh = max(floor(cwnd/2), MSS)` and `cwnd = ssthresh + 3 MSS`; additional duplicate ACKs increase cwnd by one MSS. The next new ACK returns cwnd to ssthresh. Tahoe instead resets cwnd to one MSS on triple duplicate ACKs. Both algorithms reset cwnd to one MSS on timeout. The `plot` command records cwnd and ssthresh as a step chart.

### Flow control (B1)

Reliable modes limit new outstanding data using `min(cwnd, rwnd)` in bytes. The default receive buffer is 64,000 bytes with immediate application consumption. A slow reader and small buffer can be configured with `flow`. When rwnd is zero, a payload-free Zero Window Probe requests a window update without entering the destination file or being counted as a duplicate ACK for fast retransmit.

## Console output and measurement (M7)

The result block includes Mode, Status, File, Packets Sent (Retransmissions, FastRtx, Timeouts), Completion Time, Throughput, Goodput, Final EstRTT, Final RTO and Integrity. Status values include OK, CONNECTION_ERROR and INVALID_INPUT; integrity is MATCH, MISMATCH or unavailable.

Packets Sent counts DATA attempts at the channel entry, including dropped attempts, not control traffic. Completion Time for a successful transfer is measured from the beginning of DATA transmission to receipt of the final report, excluding handshake and TIME_WAIT. For a failed connection, elapsed attempt time is reported. Throughput is all attempted DATA bytes divided by 1024 and the measured duration; goodput uses unique saved bytes over the same duration. Integrity requires both length and SHA-256 to match. Raw UDP may legitimately produce OK/MISMATCH when its final report arrives but DATA has been lost.

## Official acceptance tests

Start the independent Receiver and Sender first. Enter commands in the Sender prompt, not the operating-system shell.

| Test | Command / action | Expected behavior |
|---|---|---|
| T1 | `send sample.bin raw 0.1 0 0 0` | Zero retransmissions; MISMATCH if DATA is lost |
| T2 | `send sample.bin gbn 0 0 0 0` | Handshake, zero retransmissions, MATCH, FIN |
| T3 | `send sample.bin stop_and_wait 0.1 0 10 0` | LOSS, TIMEOUT, RETRANSMIT, MATCH |
| T4 | `send sample.bin stop_and_wait 0 0.1 10 0` | Receiver checksum error, sender timeout and retransmission, MATCH |
| T5 | `send sample.bin gbn 0.05 0 20 0` | Pipelining, loss recovery, MATCH |
| T6 | `send sample.bin gbn 0 0 10 0.1` | Out-of-order handling, duplicate ACKs, MATCH |
| T7 | `send sample.bin gbn 0.05 0 15 0` | FAST_RTX after three duplicate ACKs, positive FastRtx |
| T8 | `plot` immediately after T7 | `cwnd_plot.png` showing Reno phases and timeout recovery |
| T9 | Stop Receiver; `send sample.bin gbn 0 0 0 0` | CONNECTION_ERROR without a crash; prompt returns |
| T10 | `send missing.bin gbn 0 0 0 0`, then `exit` | INVALID_INPUT and clean exit with Bye. |

Timing, rates, packet numbers and counts depend on the seed and system scheduling. For reproducible T7/T8, `demo` deliberately drops the first attempts of segments 96 and 512 on `sample.bin`, with 15 ms one-way delay. This allows fast retransmit and timeout to be demonstrated; deterministic injection is permitted by the assignment.

### Bonus tests (B1–B4)

Restart Receiver and Sender after T10.

| Test | Procedure | Expected behavior |
|---|---|---|
| B1 | `flow 3000 190`, then `send sample.bin gbn 0 0 10 0`, then `flow default` | Zero advertised window, probe, resumed transmission and MATCH; a smaller file is useful for a shorter demo. |
| B2 | `send sample.bin sr 0.05 0 20 0`; `compare_arq sample.bin 0.05 20` | Individual ACKs, reorder buffering, selective retransmission and goodput comparison |
| B3 | `compare_cc sample.bin 0.03 20` | Reno/Tahoe time and goodput results; `tahoe_vs_reno.png` |
| B4 | `dashboard on`, then perform a transfer | Live cwnd, ssthresh and throughput charts |

### Automated verification

Run in the project directory, outside the Sender prompt:

```powershell
python verify.py
python -m unittest -v
python verify_ultimate.py
```

`verify.py` launches independent console processes on an available UDP port, uses isolated output directories, and writes new logs, plots and replay to `verification/`. It checks T1–T10 and B1–B4, including byte-for-byte reconstruction in Raw mode, checksum rejection, controlled loss, Reno phases, error handling, zero-window recovery, single-gap SR recovery, Tahoe/Reno comparisons and changing live dashboard snapshots. B1 uses a smaller file for faster automated verification; B2 uses a controlled loss of segment 19. `verify_ultimate.py` exercises the local HTTP API with real UDP endpoints and a 64,000-byte file. Core unit/integration tests cover empty files, partial segments, Unicode paths, sequence wraparound, bounded SR buffers, duplicate control messages, missing final ACK, interrupted receiver, complete loss, and timer/congestion formulas.

The top-level `test_results.txt`, `bonus_results.txt`, `unit_test_results.txt` and `ultimate_test_results.txt` contain fresh V12 Linux verification results. `command_center_acceptance.txt` and the earlier version evidence folders contain historical results. `V6_VALIDATION.txt` documents V6-specific checks and their limitations. The default protocol parameters remain the assignment parameters; the optional Research Designer can override selected parameters for separate experiments. Run the tests on the submission machine to confirm the final environment.

## Ultimate V6 graphical features (beyond the assignment)

| Feature | Description |
|---|---|
| Network Arena / Topology Studio | Default view: neon topology, actual UDP endpoint ports, sampled DATA/ACK animations, loss/corruption and retransmission indicators, per-lane metrics, live cwnd samples and event tape. Full screen and Pause motion are available; Pause motion affects visualization only. |
| Network Battle | Four concurrent real transfers (Raw, Stop-and-Wait, GBN, SR) using the same file and seed-based fault model. Each lane uses its own receiver. The winner is the highest goodput among OK/MATCH runs. Raw progress before completion measures attempted bytes. CPU scheduling affects measured rates. |
| Packet Journey | Controlled first-attempt drops near segment 96 and at the final segment. Replay recorded observations using filters, previous/next, timeline and speed controls. A checksum-valid arrival is not necessarily accepted application data. |
| Network Chaos Lab | Presets and sliders for loss, corruption, delay and reordering. Apply live faults changes future DATA attempts; delay is fixed at connection setup. Stop cancels the experiment. Extreme conditions may cause a legitimate transfer failure. |
| Endpoint consoles | Separate Sender and Receiver logs from actual socket/protocol callbacks, including ports, timestamps and protocol events. |
| Packet Inspector | Selected observation's relative and raw 32-bit sequence/ACK fields, flags, window, checksum, header and payload sizes, attempt, delay and first 16 payload bytes when available. |
| Session export | JSON report with experiment parameters, endpoints, outcome and captured observations. |
| Bilingual interface | Persian and English switching in the lab, live dashboard and replay; RTL for Persian, saved language preference when localStorage is available. Protocol identifiers, raw logs, exported data and console output remain English. |

For Arena choose **Controlled loss demo** (GBN, around 40 ms delay for visibility), **Custom live faults**, or **Four protocol race**. Select a lane below the topology to inspect its metrics. Motion is illustrative, sampled from real observations, not a complete packet capture or a measurement of transit time. The cwnd graph is sampled by the UI. Use Packet Journey or Replay for detailed examination.

### Suggested live presentation

With the separate console Receiver running, enter in Sender:

```text
dashboard on
demo
plot
replay
```

The live monitor opens in the browser; if needed open `dashboard/live_dashboard.html`. `plot` produces the PNG chart. `replay` exports a standalone HTML file, playable offline even after both console programs stop. Filter FAST_RTX and select segment 96 to show the change in Reno's window and phase; the replay includes a timeline and speed controls. A recorded sample is already included. The separate browser laboratory is another way to demonstrate real UDP communication, but does not replace the required console demonstrations.

## File layout

| Path | Purpose |
|---|---|
| `sender.py`, `receiver.py` | Independent console entry points |
| `minitcp/wire.py`, `minitcp/channel.py` | Packet format, checksum, sockets and channel simulator |
| `minitcp/transfer.py`, `minitcp/server.py` | Sender/receiver state machines, ARQ, file delivery and receiver observations |
| `minitcp/control.py` | RTT estimator and congestion controller |
| `minitcp/telemetry.py`, `minitcp/charts.py`, `minitcp/dashboard.html` | Metrics, charts, live monitor and replay |
| `lab.py`, `minitcp/lab.py`, `minitcp/lab.html`, `START_LAB.bat` | Local browser lab, API, graphical interface and Windows launcher |
| `verify.py`, `verify_ultimate.py`, `tests/test_protocol.py` | Acceptance, lab and core tests |
| `test_results.txt`, `bonus_results.txt`, other validation logs | Archived console outputs and validation records |
| `cwnd_plot.png`, `tahoe_vs_reno.png`, `transfer_replay.html` | Example output charts and recorded replay |
| `ARENA_V6_GUIDE_FA.md`, `COMMAND_CENTER_GUIDE_FA.md` | Supplementary Persian user guides |
| `sample.bin`, `requirements.txt`, `.vscode/launch.json` | Sample data, dependencies and VS Code configurations |


## V7 Network Intelligence Studio

Launch with `python lab.py` or double-click `START_LAB.bat`. The V12 unified dashboard at `/` groups 48 modules into seven categories. All seven embedded views share the same local API and remain mounted while switching modules. The legacy `--studio` option and `START_STUDIO.bat` open the same dashboard for compatibility. Direct `/classic` and `/studio` routes are retained for existing integrations. No separate receiver is needed. Academic and team details are kept in the README, not in the dashboard.

| Module | Function |
|---|---|
| Network God Mode | Arm a drop or bit corruption for the next DATA attempt or a particular sequence number, temporarily drop outgoing DATA, add a temporary DATA delay, pause incoming receiver datagrams, and clear armed faults. |
| Protocol Time Machine | Scrub, step or play through actual packet observations and captured sender/receiver state. Pending sequence numbers, timers, receiver buffer, rwnd, cwnd and RTO come from measured snapshots. |
| File Reconstruction | View accepted, attempted, missing and retried segments, inspect individual cells and independently hash the saved receiver file. |
| University Test Center | Run an official test or all 14 with the existing verifier in isolated processes, see actual PASS/FAIL status and download console transcripts. T7/T8 and T9/T10 are linked pairs. |

### Suggested presentation

1. Start a GBN Studio transfer with 60–120 ms delay. While the sender is live, leave the target blank to affect the next DATA attempt, or select a future segment (e.g. 96). Click Drop or Corrupt and look for the applied `[GOD_MODE]` message. An armed fault is not evidence that it was applied.
2. Open the Time Machine during or after the transfer. Scrub or step through the recorded events; the timers are remaining times at capture, not a running clock.
3. Open File Reconstruction and inspect the segment cells and actual SHA-256 values. Compare separate runs in Raw UDP with 10% loss versus GBN with 10% loss. A new run replaces the previous recording; export the JSON first if needed.
4. Open University Test Center and run T1, T7/T8 or all fourteen tests. The test center always uses the supplied `sample.bin` and the verifier's official scenarios (B1 uses `short.bin`). It is independent of the Studio transfer settings. Avoid concurrent tests and transfers when measuring rates. The report button shows the selected completed test transcript; it can be saved as TXT. The console verifier also accepts `python verify.py --case T7`, which runs T7 and T8 together. Run `python verify_studio.py` for four additional V7 integration scenarios.

### Scope and limits

The animation samples recorded real UDP events; it does not measure packet flight time. The temporary DATA blackout affects outgoing DATA only. Receiver input pause separately drops incoming datagrams at the receiver socket boundary for a bounded duration; it does not terminate the receiver process. The extra delay applies to outgoing DATA, not the negotiated reverse-path delay. Recovery clears pending injected faults, not packets already transmitted, lost or queued. Time Machine is read-only and uses sampled state, not a reversible protocol execution. The original source file positions are shown in the reconstruction grid even if the Raw output is shortened. The trace is bounded at 30,000 observations; omitted observations are counted. The original CLI and previous graphics remain available. Interface labels are bilingual; raw protocol traces and technical field names remain English. Direct browser navigation on Windows should be checked before presentation.


## V7.1 — SR scheduling robustness

Selective Repeat now drains already queued ACKs before processing expired individual timers. Its adaptive RTO retains the EstRTT/DevRTT formula with a minimum of max(65 ms, simulated RTT + 80 ms) to accommodate desktop scheduling jitter. GBN and Stop-and-Wait retain their original RTO policy. The official B2 check still requires exactly one retransmission in the controlled single-gap scenario. The Test Center counter uses left-to-right numerals in both languages.

See `V7_1_VALIDATION.txt` for current validation and limitations.


## V7.2 — Unified dashboard

One command (`python lab.py`) opens all eight modules. Language selection applies to both embedded views. Switching modules does not restart the server or clear the current session; a new transfer still replaces it. Time Machine and File Reconstruction require a Studio session (start it from God Mode). The protocol engine, verifier and SR fix from V7.1 are unchanged.


## V8 — Network Engineering Suite

Launch once with `python lab.py` (or `START_LAB.bat`). The fourteen V8 modules remain available alongside the V9 and V10.2 modules in the same bilingual local dashboard. The legacy `--studio` switch still opens the same interface. Academic and team details are intentionally documented here only.

| Module | How to use | Data source |
|---|---|---|
| Live Sliding Window | Start a transfer in Arena or God Mode, then select tab 09. Choose a lane and follow the send base or page through sequence space. | Actual sender/receiver snapshots, pending sequence numbers, timers, cwnd and rwnd. Raw UDP does not have a reliable send window. |
| Network X-Ray | Tab 10: select a captured datagram or a corruption pair. | Exact transmitted Mini-TCP bytes; all 16-bit checksum calculation words, binary header and actual before/after XOR bit mask. |
| Network Intelligence | Tab 11: inspect a completed run or compare lanes from Network Battle. Export JSON. | Measured rates, counts, integrity, deterministic rules. The efficiency index is a heuristic (100 × delivered fraction × goodput/throughput), not a standardized network-health metric. Rankings compare completed MATCH lanes in the same experiment only; not a trained AI model. |
| Network Benchmark | Tab 12: choose loss, corruption or delay sweep; select modes and repeat count. Run, then download CSV. | Sequential real UDP transfers on an 8/16/32 kB prefix of the bundled sample, paired seed per repetition, up to 60 trials. Graph shows mean verified MATCH goodput only; table includes every trial. |
| Wireshark Export | Tab 13: download PCAP for the selected session lane, open in Wireshark and filter UDP or the actual ports. | Actual UDP payload bytes and ports from successful `sendto` calls, with reconstructed IPv4/UDP envelopes (DLT_RAW). This is **application-level capture**, not NIC/OS capture. Packets discarded before send are not included. No root privileges or Wireshark installation required to generate the file. |
| Custom File Transfer | Tab 14: choose a local file up to 2,000,000 bytes, select Use selected file, configure mode/loss/delay and Start real transfer. Download received bytes. Restore default when done. | Local temporary storage, actual UDP transfer, independently hashed saved bytes, image preview for PNG/JPEG/GIF/WebP when decodable. Changing source clears the current session. |

All experiments are local. Selecting a custom file changes the source for every lab tab; official acceptance tests and benchmark always use the bundled `sample.bin`. Only one interactive experiment, benchmark, or acceptance-test run may start at a time to reduce timing interference. Capture is bounded to 20,000 datagrams or 8 MB per lane, with an omitted-count indicator; corruption pairs are bounded to 1,000 per lane. The captured datagram details and PCAP exclude any packets rejected before the socket send; corruption pairs record the channel transformation, even before queued transmission. Existing console workflows and acceptance criteria remain unchanged. The new channel hooks are disabled unless the browser lab enables them.

Run `python verify_engineering.py` for V8 integration tests. See `V8_VALIDATION.txt` for exact current results and limitations. The existing archived evidence files retain their original version history.


## V9 — Advanced Network Simulator

Launch `python lab.py` or `START_LAB.bat`. No separate server or receiver command is needed. All 38 modules use one local dashboard. Team and academic details stay in this document. The original CLI workflow and acceptance criteria remain available.

| Module | Usage and interpretation |
|---|---|
| Attack & Defense (15) | Click Run four robustness tests. Each case sends exactly one controlled extra datagram to this project's own isolated loopback receiver. Cases cover duplicate data, bad checksum, out-of-range sequence, and short header. The last case is silently rejected by the existing receiver; evidence is indirect (injection + acceptance of all legitimate segments + matching saved bytes), not a security certification. This is not a scanner or external-target testing tool. |
| Topology Builder (16) | Add or remove one to five UDP relays; set each outgoing relay's DATA loss/corruption (0–20%) and bidirectional delay (0–40 ms). Start a routed transfer of a 24,000-byte sample prefix. Every relay owns a distinct loopback UDP socket and forwards both directions; counters record actual forwarding. Dragging nodes changes drawing coordinates, not route order. This is a linear relay chain, not an IP routing simulator. |
| Visual File Transfer (17) | Choose an optional local image or use the included generated test pattern. The browser converts images to RGB and downsizes to a maximum of 128×128. All four UDP modes send the same raster bytes under the selected loss and delay. The Raw display places actual saved chunks at their accepted sequence offsets, marking missing pixels dark. It is an offset-mapped visualization, not a decoded corrupt JPEG/PNG. |
| TCP Showdown (18) | Run an optional application-level OS TCP vs GBN vs SR baseline with the bundled 512,000-byte payload on localhost and no injected faults. Reported wall time includes connection and integrity acknowledgement. OS TCP receives in memory while Mini-TCP saves to disk; protocol and teardown costs differ. No claim is made about equal wire overhead, OS retransmissions, or superiority under WAN conditions. The OS TCP socket appears only in `minitcp/advanced.py`, not the mandatory UDP transport. |
| Digital Twin (19) | Run the topology configured in tab 16 and inspect its adjustable isometric 3D-style canvas. Sampled animation is driven by actual relay forwarding events, not precise packet transit time. Pause motion with the toggle. This is a 2D canvas projection, not a full 3D physics engine. |
| Technical Report (20) | After experiments finish, generate and download the English PDF. Includes current base-lab and latest advanced-run outcomes, measured congestion curves and goodput where available, topology and benchmark when present, and current Test Center statuses. Only current-session data are exported; a new advanced experiment replaces the previous advanced results. Unrun cases are not marked PASS. Matplotlib is required as already listed in requirements. |

### Suggested defense workflow

1. Run University Test Center and save the real console evidence.
2. In Visual File Transfer, keep loss at 10% and transfer all four modes. Compare missing bytes, SHA-256 integrity and retransmissions.
3. Configure two relays in Topology Builder and start GBN or SR; switch to Digital Twin while it runs.
4. Generate the Technical Report before starting another advanced experiment to preserve that topology's evidence.
5. Run the independent TCP comparison or the receiver robustness tests if desired. These are supplementary, not grading requirements.

### Validation

`python verify_advanced.py` runs six additional tests. See `FINAL_VALIDATION.txt` for current validation; the V9 evidence is historical. The local HTTP coordinator blocks simultaneous original-lab, advanced, benchmark and acceptance starts to reduce timing interference. All advanced sockets bind to 127.0.0.1. On a given desktop, rates and timing-dependent behavior may differ. The final package was tested on Linux; verify on Windows before submission. The advanced UI is bilingual for major headings and actions, with technical labels and logs retained in English.


## V10.2 — Research Platform (modules 21–28)

| Module | Operation and measured results |
|---|---|
| 21 — Multi-Client Network | Select 2–5 clients, protocol, loss, delay and common capacity. Each session has a real UDP sender and its own UDP receiver. Their outgoing datagrams share a sender-side FIFO serialization schedule. Colored topology motion is a sampled visualization of actual send/ACK/drop observations; it is not exact packet transit timing or an independent router process. Peak queue wait and final rates are measured. |
| 22 — Live Network Monitor | While a Research experiment runs, the server samples process CPU and resident memory at approximately 250 ms intervals. CPU percentage is relative to one logical core and can exceed 100%. Linux reads current RSS; the Windows path uses GetProcessMemoryInfo. Unavailable measurements are shown as missing, not fabricated. This is process monitoring, not whole-machine network monitoring. |
| 23 — Stress Test | Run 2–20 consecutive real transfers with independently seeded impairment, view progress, verify integrity, cancel between or during transfers. This is a bounded classroom workload, not an unlimited load generator. |
| 24 — Protocol Designer | Change initial cwnd, ssthresh, duplicate-ACK threshold (GBN), initial RTO and RTO floor. View the actual cwnd/ssthresh trace and results. SR uses independent ACKs, so GBN's duplicate-ACK trigger does not apply to SR. The official defaults are unchanged. |
| 25 — Scenario Builder | Save, load and delete Research settings for Multi-Client, Stress, Designer or LAN. Scenarios are stored in the user's home directory (`.minitcp-research-scenarios.json`); the file is not bundled with the submission. |
| 26 — Real LAN Transfer | Send a 120,000-byte sample prefix to an authorized private IPv4 receiver. Start the remote receiver with the explicit bind option described below. File size and integrity are from the receiver's closing report. |
| 27 — Fairness Lab | Jain's index is calculated from the latest completed multi-client goodputs, not from invented or instantaneous data. A later Research experiment does not erase the last completed multi-client result. |
| 28 — Presentation Mode | Focus view hides the outer navigation; toggle it again to restore navigation. The presentation button attempts browser fullscreen where allowed. Browser support and permissions may vary. |

### LAN demonstration (optional, trusted private network only)

1. On the receiving computer, use `ipconfig` (Windows) to identify its private IPv4 address. Run `python receiver.py --bind 192.168.1.20` replacing the example address with that computer's actual address. Default port: UDP 9000. Use a dedicated output folder and allow inbound UDP only on the trusted private network if the firewall requires it. Do not expose this unauthenticated educational protocol to the Internet.
2. On the sending computer run `python lab.py`, open module 26, enter that IPv4 address and UDP port, then run LAN transfer. Confirm `OK`, `MATCH`, and 120,000 received bytes. The destination writes `recv_payload.bin`. Two separate physical computers have not been tested in the supplied environment; the final Linux test used an independent receiver process bound to a non-loopback interface on the same host.
3. For mandatory CLI tests, keep the default `python receiver.py` on loopback.

### Final verification

Run `python verify.py` for all 14 official cases or open module 08 and select **Run all 14**. The official cases use independent processes and unchanged acceptance criteria. For optional integration checks run the following separately (no other experiments running):

```powershell
python -m unittest -q tests.test_protocol
python verify_ultimate.py
python verify_studio.py
python verify_engineering.py
python verify_advanced.py
python verify_research.py
```

`FINAL_VALIDATION.txt` and `final_evidence/` record actual checks from this edition. The package's root chart and console transcripts are refreshed from the official verifier. Historical version evidence is retained for comparison. The graphical navigation and selected Research workflows were tested using Chromium connected through a test bridge to the real local HTTP API, since direct browser localhost navigation was restricted in the test environment. The full Windows run and physical two-PC LAN demonstration remain to be confirmed. Technical labels and raw protocol logs remain English where appropriate; some Research explanatory text is also English. Review the proposed team responsibilities against actual work before submitting.


## V11 — Network Mission Control (modules 29–38)

Start with `python lab.py`. Mission Control opens first; use the six category buttons to switch among all 38 modules. All existing CLI and GUI modules remain available. No additional dependencies beyond the original requirements.

| Module | What to do | Evidence and scope |
|---|---|---|
| 29 Mission Control | Open the home page; start an existing Arena experiment via its shortcut. | Current lab lanes, data attempts, congestion-window samples, official test status, other module status and archive count. The topology depicts the actual original-lab lanes; no invented traffic. |
| 30 Forensics | Run Auto Demo or a fault scenario; select Mission (last trial) or Network Lab (first lane). | Correlates observed faults with subsequent events for the same segment. It is not proof of causation for every event. |
| 31 Learning Academy | Select one of seven lessons, read the explanation, and run the scenario. | Handshake, checksum, RTO, GBN, SR, Reno and flow-control scenarios send real bytes using existing protocols. |
| 32 Protocol Optimization | Choose GBN/SR, loss and delay; run the sweep. | Four configurations, two paired seeds, 24 kB prefix of the selected startup file. Only configurations with both independently byte-verified MATCH trials are ranked by mean goodput. This is a bounded grid search, not AI or universal optimality. |
| 33 Tournament | Choose delay and run. | Four modes across 0/5/10% loss. A mode qualifies for the ranking only if all three transfers are verified MATCH. Raw results are included but may be incomplete. |
| 34 History | View the comparison table and download JSON. | Last 100 completed experiment summaries in `mission_history.json`; mission captures retain the latest trial's last 1,000 events. The periodic observer archives completed Lab, Benchmark, Advanced and Research snapshots; it may miss very rapid overwritten results. No packet payloads are archived by this module. |
| 35 Heatmap | Choose protocol and run. | Nine real trials (0/5/10% loss × 0/10/25 ms delay). Each cell displays measured goodput and integrity, including incomplete Raw results. |
| 36 Sequence Diagram | Select source. | First 35 matching observed packet events in the bounded available capture, not a reconstruction of every wire event. |
| 37 Auto Demo | Choose delay and run. | Four sequential stages: Raw gap, clean GBN, GBN recovery and SR recovery. The table retains each result; last-trial capture remains available for analysis. |
| 38 Regression Center | Run the seven original suites. | 60 existing checks, executed in isolated working directories; full captured output per suite, actual exit status. Cancellation takes effect between suites. No new test is counted in this inventory. |

To run the new V11 integration checks: `python verify_mission.py` (nine checks); add `--regression` to also execute the complete Regression Center and verify its results. Existing `python verify.py` still runs the 14 university cases. V11 does not modify the mandatory protocol implementation or defaults.

The local archive is generated during use, not shipped with personal experiment data. Browser evidence in `V11_evidence/` was obtained with a bridge to the actual local HTTP server due to browser navigation restrictions in the test environment. See `V11_VALIDATION.txt` for exact current results and remaining platform/coverage limits.


## V11 — Network Mission Control

Start with `python lab.py`. The unified dashboard opens Mission Control and groups all 38 modules by category. The earlier 28 modules remain available. Team details remain in this README only.

| Module | Function |
|---|---|
| Mission Control | Overview of actual lab sessions, results and test status |
| Network Forensics | Correlates observed faults and later events by segment number |
| Learning Academy | Seven guided UDP experiments |
| Protocol Optimization | Four configurations, two paired seeds each; compare measured results |
| Network Tournament | Four modes across three loss levels |
| Experiment History | Local JSON archive, up to 100 records; download from UI |
| Network Heatmap | Nine measured delay/loss combinations |
| Sequence Diagram | Observed control and data/reply events |
| Auto Demo | Four real UDP transfer stages |
| Regression Center | Runs seven existing verification suites (60 checks) |

Run `python verify_mission.py` to check the nine V11 integration cases and `python verify_mission.py --regression` to include the tenth case (the complete regression center). The full run may take several minutes. Mission experiments use up to 24,000 bytes of the source for classroom responsiveness. The archive is local (`mission_history.json`, created at runtime); forensics correlates observations rather than proving causality. Optimization compares a bounded grid, not a global optimum. Sequence and forensic views reflect the current/latest trial, not a complete network capture. Regression Center runs the prior 60 checks, not its own integration test. See `FINAL_VALIDATION.txt` and `V11_evidence/` for results and limitations.


## V12 — Virtual Network OS (modules 39–48)

Run `python lab.py` or `START_LAB.bat`. The default page is the Virtual Network OS desktop. Search for applications, open them in movable, resizable browser windows, minimize/restore via the taskbar, maximize or close. All 47 other modules can be launched as tools; no second lab server is required. Multiple views can be open at once, but the existing coordinator allows only one experiment at a time to protect timing and test results. This is a browser workspace, not a guest operating system.

| Module | Actual implementation |
|---|---|
| 39 Virtual Network OS | Same-origin windowed applications; shared experiment state, independent views |
| 40 3D Network World | Perspective projection of 3D coordinates with drag rotation, zoom, node selection, sampled packet animation and event replay |
| 41 Network Detective | Controlled first-attempt channel fault at segment 8; actual sender evidence, two difficulty settings and session score |
| 42 Automatic Failover | Two loopback UDP relay sockets and stable endpoint gateways. Intentional primary-forward failure after the eighth DATA attempt; timer-based backup activation and ordinary ARQ recovery |
| 43 Multi-Path Transfer | Round-robin forwarding of DATA over both real UDP relay sockets; control/reverse messages follow the selected primary route |
| 44 Adaptive Protocol | Three measured probes (GBN, SR, Stop-and-Wait) with the same configured loss, delay and seed; fastest independently verified goodput is selected for a repeat trial |
| 45 Traffic Generator | Bounded local UDP background datagrams from a dedicated socket to a local sink, competing in the shared forward queue |
| 46 QoS Laboratory | Separate FIFO and foreground-priority trials; queue peak, forwarded/background delivery, mean wait and transfer goodput |
| 47 Flight Recorder | Persistent bounded archive of the last 30 V12 experiments, with up to 3,000 observed events per experiment; JSON download and recorded-event replay |
| 48 Network Audio | Opt-in Web Audio tones for sampled observed DATA, ACK, loss, corruption, timeout and route-change events; mute available |

The laboratory uses private loopback sockets only. Routing envelopes are removed before the original receiver processes a packet. The primary outage is a controlled laboratory forward-path fault, and its detection is a timer model, not an actual routing protocol or router failure. Animation is event-driven visualization, not a synchronized packet capture. The 3D scene is rendered using Canvas with perspective projection rather than WebGL. QoS models a bounded shared forward queue; reverse ACKs are not shaped by this queue. Background traffic generation stops at the end of the experiment or after the configured 1.6-second window, so received counts and durations may differ between queue policies. Adaptive selection is based on these measured short trials, not a guarantee of optimal performance. Each V12 trial uses the first 32,000 bytes of the source; use bundled `sample.bin` for fault scenarios.

`python verify_world.py` runs eight independent V12 backend checks. The Mission / Regression Center now runs nine suites: 60 original checks, 9 V11 integration checks and 8 V12 checks (77 total), with no recursive call. Run `python verify_mission.py --regression` to verify that orchestration itself as a separate integration check. Run `python verify.py` for just the 14 university checks. The previous regression count of 60 in historical V11 sections refers to V11 only.

Runtime archive `flight_records.json` is created locally and can be downloaded from Flight Recorder. No personal data or experiment archive is shipped. The original Mini-TCP protocol defaults are unchanged. See `V12_VALIDATION.txt` and `V12_evidence/` for exact current verification and limitations.
