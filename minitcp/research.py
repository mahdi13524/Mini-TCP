"""V10.1 research platform experiments for Mini-TCP.

Adds polished classroom-friendly experiments while keeping the mandatory
assignment code paths intact.
"""
from __future__ import annotations
import hashlib, json, os, tempfile, threading, time, sys, ipaddress
from .wire import ACK
try:
    import resource
except Exception:  # pragma: no cover - unavailable on Windows
    resource = None
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Any, List, Optional

from .channel import Impairment
from .server import Receiver
from .transfer import Transfer, open_source
from .wire import MSS


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def jain(values: List[float]) -> float:
    vals = [max(0.0, float(v)) for v in values if v is not None]
    if not vals:
        return 0.0
    s = sum(vals)
    ss = sum(v * v for v in vals)
    return 0.0 if ss <= 0 else (s * s) / (len(vals) * ss)


class SharedBottleneck:
    """A tiny shared-link controller used only by the V10.1 research lab.

    It serializes sender-side transmit calls across multiple transfers to create
    a genuine shared bottleneck instead of independent paths.
    """
    def __init__(self, rate_kib_s: float = 420.0, prop_delay_ms: float = 4.0):
        self.rate_Bps = max(1.0, float(rate_kib_s) * 1024.0)
        self.prop = max(0.0, float(prop_delay_ms) / 1000.0)
        self.lock = threading.Lock()
        self.free_at = time.monotonic()
        self.samples: List[Dict[str, Any]] = []
        self.peak = 0.0

    def wrap(self, raw_send, owner: str):
        def throttled(data, peer):
            size = len(data)
            with self.lock:
                now = time.monotonic()
                start = max(now, self.free_at)
                tx = size / self.rate_Bps
                finish = start + tx
                self.free_at = finish
                queue_ms = max(0.0, (start - now) * 1000.0)
                self.samples.append({
                    'owner': owner,
                    't': round(now, 6),
                    'bytes': size,
                    'queue_ms': round(queue_ms, 3),
                    'finish_t': round(finish, 6),
                })
                self.samples = self.samples[-500:]
                self.peak=max(self.peak,queue_ms)
            wait = max(0.0, finish + self.prop - time.monotonic())
            if wait > 0:
                time.sleep(wait)
            raw_send(data, peer)
        return throttled


class Research:
    def __init__(self, sample_file: str):
        self.sample_file = Path(sample_file).resolve()
        self.sample_data = self.sample_file.read_bytes()[:180_000]
        self.lock = threading.RLock()
        self.active = False
        self.kind: Optional[str] = None
        self.rows: List[Dict[str, Any]] = []
        self.logs: List[str] = []
        self.cancelled = False
        self.config: Dict[str, Any] = {}
        self.started = 0.0
        self.thread = None
        self.monitor_thread = None
        self.scenario_file = Path.home() / '.minitcp-research-scenarios.json'
        self.saved_scenarios: Dict[str, Dict[str, Any]] = self._load_scenarios()
        self.monitor_samples: List[Dict[str, Any]] = []
        self.latest_multi: Dict[str, Any] = {}
        self.traffic=[]; self.serial=0; self.progress={}; self.bottleneck=None; self.cpu_sample=None

    def _load_scenarios(self):
        try:
            return json.loads(self.scenario_file.read_text(encoding='utf-8'))
        except Exception:
            return {
                'Balanced GBN': {'kind':'multi','mode': 'gbn', 'loss': 2, 'delay': 10, 'clients': 3, 'iterations': 5, 'initial_cwnd': 1, 'ssthresh': 16, 'timer_floor_ms': 65, 'dup_thresh': 3},
                'Harsh SR': {'kind':'designer','mode': 'sr', 'loss': 8, 'delay': 20, 'clients': 3, 'iterations': 4, 'initial_cwnd': 1, 'ssthresh': 16, 'timer_floor_ms': 85, 'dup_thresh': 3},
                'Long stability': {'kind':'stress','mode': 'gbn', 'loss': 1, 'delay': 5, 'clients': 2, 'iterations': 10, 'initial_cwnd': 1, 'ssthresh': 16, 'timer_floor_ms': 65, 'dup_thresh': 3},
            }

    def _save_scenarios(self):
        try:
            tmp=self.scenario_file.with_suffix('.tmp');tmp.write_text(json.dumps(self.saved_scenarios, indent=2), encoding='utf-8');tmp.replace(self.scenario_file)
        except OSError as exc:
            raise ValueError(f'Cannot save scenarios: {exc}') from exc

    def state(self):
        with self.lock:
            return {
                'active': self.active,
                'kind': self.kind,
                'rows': list(self.rows),
                'logs': self.logs[-320:],
                'cancelled': self.cancelled,
                'config': dict(self.config),
                'started': self.started,
                'monitor': list(self.monitor_samples[-240:]),
                'scenarios': self.saved_scenarios,
                'latest_multi':self.latest_multi,'traffic':self.traffic[-240:],'progress':dict(self.progress),
                'queue_peak_ms':round(self.bottleneck.peak,3) if self.bottleneck else None,
                'presentation_hint': 'Use fullscreen + Presentation Mode for a clean defense view.',
            }

    def log(self, message: str):
        with self.lock:
            self.logs.append(message)
            self.logs = self.logs[-1600:]

    def start(self, data: Dict[str, Any]):
        kind = data.get('kind')
        if data.get('mode','gbn') not in ('gbn','sr','raw','stop_and_wait'): raise ValueError('Invalid protocol')
        for k,lo,hi in [('loss',0,20),('delay',0,50),('bottleneck_kib_s',64,2048)]:
            if k in data and not lo<=float(data[k])<=hi: raise ValueError('Invalid '+k)
        if kind not in {'multi', 'stress', 'designer', 'lan'}:
            raise ValueError('Invalid V10 research experiment')
        with self.lock:
            if self.active:
                raise ValueError('Research platform is already running')
            self.active = True
            self.cancelled = False
            self.kind = kind
            self.rows = []
            self.logs = []
            self.monitor_samples = []
            self.traffic=[]; self.progress={}; self.bottleneck=None; self.cpu_sample=None
            self.started = time.monotonic()
            self.config = dict(data)
            self.thread = threading.Thread(target=self._worker, args=(kind, dict(data)), daemon=True)
            self.monitor_thread = threading.Thread(target=self._monitor_loop, args=(self.started,), daemon=True)
            self.monitor_thread.start()
            self.thread.start()

    def cancel(self):
        with self.lock:
            self.cancelled = True

    def save_scenario(self, data: Dict[str, Any]):
        name = str(data.get('name', '')).strip()
        config = data.get('config')
        if not name or len(name)>80 or not isinstance(config, dict) or config.get('kind') not in ('multi','stress','designer','lan'):
            raise ValueError('Scenario name and config are required')
        with self.lock:
            self.saved_scenarios[name] = dict(config)
            self._save_scenarios()
            return {'ok': True, 'scenarios': self.saved_scenarios}

    def delete_scenario(self, data: Dict[str, Any]):
        name = str(data.get('name', '')).strip()
        with self.lock:
            self.saved_scenarios.pop(name, None)
            self._save_scenarios()
            return {'ok': True, 'scenarios': self.saved_scenarios}

    def _sample_monitor(self, note=''):
        if resource is not None:
            usage = resource.getrusage(resource.RUSAGE_SELF)
            try:
                rss_kb = usage.ru_maxrss if sys.platform != 'darwin' else usage.ru_maxrss / 1024
            except Exception:
                rss_kb = 0
            cpu_user_s, cpu_sys_s = round(usage.ru_utime, 3), round(usage.ru_stime, 3)
        else:
            rss_kb = None
            cpu_user_s, cpu_sys_s = round(time.process_time(), 3), 0.0
        if sys.platform.startswith('linux'):
            try: rss_kb=int(next(x.split()[1] for x in Path('/proc/self/status').read_text().splitlines() if x.startswith('VmRSS:')))
            except (OSError,StopIteration,ValueError): pass
        elif sys.platform=='win32':
            try:
                import ctypes as c
                from ctypes import wintypes as w
                class PMC(c.Structure):
                    _fields_=[('cb',w.DWORD),('PageFaultCount',w.DWORD)]+[(k,c.c_size_t) for k in ('PeakWorkingSetSize','WorkingSetSize','QuotaPeakPagedPoolUsage','QuotaPagedPoolUsage','QuotaPeakNonPagedPoolUsage','QuotaNonPagedPoolUsage','PagefileUsage','PeakPagefileUsage')]
                kernel=c.WinDLL('kernel32');kernel.GetCurrentProcess.restype=w.HANDLE
                psapi=c.WinDLL('psapi');psapi.GetProcessMemoryInfo.argtypes=[w.HANDLE,c.POINTER(PMC),w.DWORD];psapi.GetProcessMemoryInfo.restype=w.BOOL
                m=PMC();m.cb=c.sizeof(m)
                if psapi.GetProcessMemoryInfo(kernel.GetCurrentProcess(),c.byref(m),m.cb): rss_kb=m.WorkingSetSize//1024
            except (OSError,AttributeError): pass
        now=time.monotonic();cpu=time.process_time();prev=self.cpu_sample;self.cpu_sample=(now,cpu)
        cpu_pct=round(100*(cpu-prev[1])/max(.001,now-prev[0]),2) if prev else None
        sample = {
            't': round(time.monotonic() - self.started, 3),
            'cpu_user_s': cpu_user_s,
            'cpu_sys_s': cpu_sys_s,
            'rss_kb': int(rss_kb) if rss_kb is not None else None, 'cpu_pct':cpu_pct,
            'note': note,
        }
        with self.lock:
            self.monitor_samples.append(sample)
            self.monitor_samples = self.monitor_samples[-500:]

    def _monitor_loop(self,generation):
        while True:
            with self.lock:
                active = self.active and generation==self.started
                kind = self.kind
            if not active:
                break
            self._sample_monitor(kind or 'run')
            time.sleep(0.25)

    def _one_udp(self, payload: bytes, mode: str, loss: float, delay: float, tweaks=None,
                 peer=None, shared_bottleneck: SharedBottleneck | None = None, owner='A',seed=2026):
        tweaks = tweaks or {}
        tmp=tempfile.TemporaryDirectory(prefix='minitcp-research-');folder=Path(tmp.name)
        src = folder / 'payload.bin'
        src.write_bytes(payload)
        out_dir = folder / 'recv'
        out_dir.mkdir()
        stop = threading.Event()
        rx = None
        thread = None
        try:
            local_rx = peer is None
            if local_rx:
                rx = Receiver(('127.0.0.1', 0), out_dir, log=lambda m: self.log(m))
                thread = threading.Thread(target=rx.run, args=(stop,), daemon=True)
                thread.start()
                peer = rx.sock.getsockname()
            def traffic(direction,length):
                with self.lock:
                    self.serial+=1
                    self.traffic.append(dict(id=self.serial,owner=owner,direction=direction,length=length,t=round(time.monotonic()-self.started,4)))
                    self.traffic=self.traffic[-500:]
            def observe(action,packet,seq,attempt,delay):
                if action=='RX' and packet.flags & ACK: traffic('ack',len(packet.payload))
                elif action=='DROP': traffic('drop',len(packet.payload))
            def snapshot(d):
                with self.lock: self.progress[owner]=dict(d)
            with open_source(src) as source:
                t = Transfer(source, mode, Impairment.parse(loss / 100.0, 0, delay, 0), peer, seed,
                             log=self.log, cancel=lambda: self.cancelled, observe=observe,snapshot=snapshot,
                             dup_thresh=int(tweaks.get('dup_thresh', 3)))
                if tweaks.get('timer_floor_ms'):
                    t.rtt.timer_floor = max(0.001, float(tweaks['timer_floor_ms']) / 1000.0)
                    t.rtt.rto = max(t.rtt.timer_floor, t.rtt.rto)
                if tweaks.get('initial_rto_ms'): t.rtt.rto=max(t.rtt.timer_floor,float(tweaks['initial_rto_ms'])/1000)
                if mode in ('gbn', 'sr'):
                    if tweaks.get('initial_cwnd'):
                        t.cc.cwnd = float(int(tweaks['initial_cwnd']) * MSS)
                    if tweaks.get('ssthresh'):
                        t.cc.threshold = int(tweaks['ssthresh']) * MSS
                if shared_bottleneck is not None:
                    t.link.out.transmit = shared_bottleneck.wrap(t.link.out.transmit, owner)
                t.link.out.capture=lambda data,src,dst: traffic('data',len(data))
                started = time.monotonic()
                result = t.run()
                wall = time.monotonic() - started
                rates = result.rates() or (None, None)
            received_path = out_dir / 'recv_payload.bin'
            saved = received_path.read_bytes() if (local_rx and received_path.exists()) else b''
            received_bytes = result.received if result.received is not None else len(saved)
            integrity = result.integrity if result.integrity else (digest(saved) == digest(payload) and 'MATCH' or 'MISMATCH')
            row = {
                'mode': mode,
                'status': result.status,
                'integrity': integrity,
                'seconds': result.seconds,
                'wall': wall,
                'received': received_bytes,
                'retx': result.retransmissions,
                'timeouts': result.timeouts,
                'attempts': result.attempts,
                'throughput': rates[0],
                'goodput': rates[1],
                'source_sha256': digest(payload),
                'received_sha256': digest(saved) if local_rx and received_path.exists() else digest(payload) if integrity=='MATCH' else None,
                'points':t.trace.data(compact=True)['points'], 'fast':result.fast, 'rtt_ms':result.est*1000 if result.est is not None else None,
            }
            if not local_rx:
                row['remote_report'] = True
            return row
        finally:
            stop.set()
            if thread:
                thread.join(timeout=1)
            if rx:
                rx.close()
            tmp.cleanup()

    def _run_multi(self, data: Dict[str, Any]):
        clients = max(2, min(5, int(data.get('clients', 3))))
        mode = data.get('mode', 'gbn')
        loss = float(data.get('loss', 0))
        delay = float(data.get('delay', 0))
        rate_kib_s = float(data.get('bottleneck_kib_s', 420.0))
        self.log(f'[MULTI] Launching {clients} parallel clients with mode={mode}, loss={loss}%, delay={delay} ms, shared bottleneck={rate_kib_s} KiB/s')
        payload = self.sample_data[:120_000]
        bottleneck = SharedBottleneck(rate_kib_s=rate_kib_s, prop_delay_ms=max(2.0, delay / 2.0))
        self.bottleneck=bottleneck
        def job(i):
            row = self._one_udp(payload, mode, loss, delay, shared_bottleneck=bottleneck, owner=f'Client {chr(65+i)}',seed=2026+i)
            row['client'] = f'Client {chr(65+i)}'
            return row
        with ThreadPoolExecutor(max_workers=clients) as pool:
            rows = [f.result() for f in [pool.submit(job, i) for i in range(clients)]]
        fairness = jain([r.get('goodput') or 0 for r in rows])
        queue_peak = bottleneck.peak
        summary = {
            'summary': 'parallel_clients',
            'clients': clients,
            'fairness_index': round(fairness, 4),
            'avg_goodput': round(sum((r.get('goodput') or 0) for r in rows) / len(rows), 3),
            'pass_count': sum(r.get('integrity') == 'MATCH' and r.get('status') == 'OK' for r in rows),
            'bottleneck_kib_s': rate_kib_s,
            'queue_peak_ms': round(queue_peak, 3),
        }
        self.latest_multi = {'rows': rows, 'summary': summary, 'samples': bottleneck.samples[-200:]}
        with self.lock:
            self.rows = rows + [summary]

    def _run_stress(self, data: Dict[str, Any]):
        iterations = max(2, min(20, int(data.get('iterations', 8))))
        mode = data.get('mode', 'gbn')
        loss = float(data.get('loss', 1))
        delay = float(data.get('delay', 5))
        self.log(f'[STRESS] Running {iterations} iterations')
        rows = []
        for i in range(iterations):
            if self.cancelled:
                break
            row = self._one_udp(self.sample_data[:90_000], mode, loss, delay,seed=2026+i)
            row['iteration'] = i + 1
            rows.append(row)
            with self.lock: self.rows=list(rows)
        ok = [r for r in rows if r.get('integrity') == 'MATCH' and r.get('status') == 'OK']
        summary = {
            'summary': 'stress',
            'iterations': len(rows),
            'success_rate': round((len(ok) / max(1, len(rows))) * 100, 2),
            'avg_seconds': round(sum(r.get('seconds') or 0 for r in rows) / max(1, len(rows)), 4),
            'avg_goodput': round(sum(r.get('goodput') or 0 for r in rows) / max(1, len(rows)), 3),
        }
        with self.lock:
            self.rows = rows + [summary]

    def _run_designer(self, data: Dict[str, Any]):
        mode = data.get('mode', 'gbn')
        loss = float(data.get('loss', 0))
        delay = float(data.get('delay', 10))
        tweaks = {
            'initial_cwnd': max(1, min(10, int(data.get('initial_cwnd', 1)))),
            'ssthresh': max(2, min(64, int(data.get('ssthresh', 16)))),
            'timer_floor_ms': max(20, min(1500, int(data.get('timer_floor_ms', 65)))),
            'dup_thresh': max(2, min(8, int(data.get('dup_thresh', 3)))),
            'initial_rto_ms':max(100,min(1500,int(data.get('initial_rto_ms',500)))),
        }
        self.log(f"[DESIGNER] mode={mode}, cwnd0={tweaks['initial_cwnd']} MSS, ssthresh0={tweaks['ssthresh']} MSS, dup_thresh={tweaks['dup_thresh']}, floor={tweaks['timer_floor_ms']} ms")
        row = self._one_udp(self.sample_data[:150_000], mode, loss, delay, tweaks=tweaks)
        row.update(tweaks)
        with self.lock:
            self.rows = [row]

    def _run_lan(self, data: Dict[str, Any]):
        host = str(data.get('host', '127.0.0.1')).strip() or '127.0.0.1'
        port = int(data.get('port', 9000))
        mode = data.get('mode', 'gbn')
        ip=ipaddress.IPv4Address(host)
        if not any(ip in ipaddress.ip_network(n) for n in ('127.0.0.0/8','10.0.0.0/8','172.16.0.0/12','192.168.0.0/16','169.254.0.0/16')): raise ValueError('Use an authorized private IPv4 LAN receiver')
        if not 1 <= port <= 65535:
            raise ValueError('LAN receiver port must be between 1 and 65535')
        self.log(f'[LAN] Sending to {host}:{port} using {mode}. Make sure receiver.py is running there.')
        row = self._one_udp(self.sample_data[:120_000], mode, 0, 0, peer=(host, port))
        row['target'] = f'{host}:{port}'
        with self.lock:
            self.rows = [row]

    def _worker(self, kind: str, data: Dict[str, Any]):
        try:
            if kind == 'multi':
                self._run_multi(data)
            elif kind == 'stress':
                self._run_stress(data)
            elif kind == 'designer':
                self._run_designer(data)
            elif kind == 'lan':
                self._run_lan(data)
        except Exception as exc:
            self.log(f'[ERROR] {exc}')
            with self.lock:
                self.rows = [{'summary': 'error', 'message': str(exc)}]
        finally:
            with self.lock:
                self.active = False
