"""Local-only Ultimate lab. Actual Mini-TCP sessions, no simulated results."""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
import hashlib
import base64
import binascii
import shutil
from .engineering import Capture, Benchmark
from .advanced import Advanced, report_pdf
from .mission import Mission
from .world import World
from .research import Research
from .wire import checked_filename
import os
import secrets
import tempfile
import threading
import time
import webbrowser

from .studio import TestCenter
from .channel import Impairment
from .server import Receiver
from .transfer import Transfer, open_source
from .wire import MODES, ACK, SYN, FIN, DATA, META, REPORT, PROBE, SACK, HEADER, relative

TEMPLATE = Path(__file__).with_name('lab.html')
MAX_FILE = 2_000_000  # bounded trace size for an interactive classroom lab
MAX_EVENTS = 30000
NAMES = {SYN:'SYN', ACK:'ACK', SYN|ACK:'SYN-ACK', FIN:'FIN', DATA:'DATA', META:'META', META|ACK:'META-ACK', REPORT:'REPORT', PROBE:'PROBE', PROBE|ACK:'WINDOW-ACK', SACK|ACK:'SR-ACK'}


def packet_details(packet):
    if packet is None:
        return dict(raw_seq=None, raw_ack=None, flags_hex=None, window=None,
                    checksum=None, checksum_status='invalid', header_size=HEADER.size,
                    payload_preview='')
    encoded = packet.encode()
    raw_seq, raw_ack, flags, window, payload_len, checksum = HEADER.unpack_from(encoded)
    status = 'valid'
    return dict(raw_seq=raw_seq, raw_ack=raw_ack, flags_hex=f'0x{flags:02X}',
                window=window, checksum=f'0x{checksum:04X}', checksum_status=status,
                header_size=HEADER.size, payload_preview=packet.payload[:16].hex(' '))


class Run:
    def __init__(self, mode, start):
        self.mode, self.start = mode, start
        self.lock = threading.RLock()
        self.events = []
        self.sender_log = []
        self.receiver_log = []
        self.endpoints = {'sender': None, 'receiver': None}
        self.dropped_events = 0
        self.state = {'meta': {'status':'Waiting'}, 'points': [], 'events': []}
        self.result = None
        self.file_evidence = None
        self.capture = Capture()
        self.tx_state = None
        self.rx_state = None
        self.saved_data = None
        self.receiver_pause_until = 0.0
        self.transfer = None
        self.error = None
        self.attempts = self.retx = self.fast = self.timeouts = 0

    def update(self, data):
        # Trace points are immutable once appended; keep a consistent snapshot.
        with self.lock:
            self.state = dict(meta=dict(data['meta']), points=list(data['points']), events=list(data['events']))

    def add(self, kind, *, side='system', **fields):
        with self.lock:
            if kind == "TX_STATE": self.tx_state = fields["state"]
            if kind == "RX_STATE": self.rx_state = fields["state"]
            if len(self.events) >= MAX_EVENTS:
                self.dropped_events += 1
                return
            event = dict(t=round(time.monotonic()-self.start, 6), kind=kind, side=side, **fields)
            self.events.append(event)
            # Keep compact, independently scrollable endpoint consoles.
            target = self.sender_log if side == 'sender' else self.receiver_log if side == 'receiver' else None
            if target is not None:
                target.append(event)

    def observe(self, action, packet, seq, attempt, delay):
        t = self.transfer
        ack = None
        if action == 'RX' and t is not None:
            ack = relative(packet.ack, t.client)
        if attempt is not None:
            with self.lock:
                self.attempts += 1
                self.retx += int(attempt > 1)
        fields = packet_details(packet)
        if action == 'CORRUPTED_TX':
            fields['checksum_status'] = 'will-fail-at-receiver'
        elif action == 'DROP':
            fields['checksum_status'] = 'not-transmitted'
        self.add(action, side='sender', packet=NAMES.get(packet.flags, hex(packet.flags)), seq=seq,
                 ack=ack, attempt=attempt, delay=round(delay*1000,2), size=len(packet.payload), **fields,
                 message=(f"{NAMES.get(packet.flags, hex(packet.flags))} #{seq}" if seq is not None else NAMES.get(packet.flags, hex(packet.flags))))

    def receive_observation(self, action, packet, seq, message):
        ack = None
        if packet is not None and action == 'RECEIVER_TX' and self.transfer is not None:
            # Receiver's ACK field acknowledges the sender's relative sequence space.
            ack = relative(packet.ack, self.transfer.client)
        fields = packet_details(packet)
        self.add(action, side='receiver', packet=NAMES.get(packet.flags, hex(packet.flags)) if packet else None,
                 seq=seq, ack=ack, message=message or (f"{NAMES.get(packet.flags, hex(packet.flags))} #{seq}" if packet else 'Packet rejected'), **fields)

    def log(self, message):
        with self.lock:
            self.fast += int(message.startswith('[FAST_RTX]'))
            self.timeouts += int(message.startswith('[TIMEOUT]') or (message.startswith('[CONN] Sending') and 'TIMEOUT' in message))
        self.add('EVENT', side='sender', message=message)

    def snapshot(self, event_offset=0, sender_offset=0, receiver_offset=0):
        with self.lock:
            points = self.state['points']
            last = points[-1] if points else None
            event_chunk = self.events[event_offset:event_offset+2000]
            sender_chunk = self.sender_log[sender_offset:sender_offset+500]
            receiver_chunk = self.receiver_log[receiver_offset:receiver_offset+500]
            return dict(mode=self.mode, meta=self.state['meta'], point=last, result=self.result,
                        error=self.error, endpoints=dict(self.endpoints), file_evidence=self.file_evidence,
                        sender_log=sender_chunk, sender_next=min(len(self.sender_log),sender_offset+len(sender_chunk)),
                        receiver_log=receiver_chunk, receiver_next=min(len(self.receiver_log),receiver_offset+len(receiver_chunk)),
                        counters=dict(attempts=self.attempts,retx=self.retx,fast=self.fast,timeouts=self.timeouts), events=event_chunk, next=min(len(self.events),event_offset+len(event_chunk)),
                        count=len(self.events), sender_count=len(self.sender_log), receiver_count=len(self.receiver_log), truncated=self.dropped_events)

class Lab:
    def __init__(self, file):
        self.file = Path(file).resolve()
        self.original_file = self.file
        self.upload_dir = tempfile.TemporaryDirectory(prefix="minitcp-upload-")
        with open_source(self.file) as src:
            if src.size > MAX_FILE:
                raise ValueError('Lab file must be at most 2 MB; use send for larger files')
            self.size = src.size
        self.lock = threading.RLock()
        self.runs = {}
        self.active = False
        self.seed = None
        self.settings = None
        self.kind = None
        self.id = 0
        self.thread = None
        self.stop_requested = False

    @staticmethod
    def settings_from(data):
        sim = Impairment.parse(data.get('loss',0), data.get('corrupt',0), data.get('delay',0), data.get('reorder',0))
        if sim.delay_ms > 500:
            raise ValueError('Lab delay must be 0–500 ms')
        return sim

    def start(self, data):
        sim = self.settings_from(data)
        kind = data.get('kind')
        if kind not in ('battle','chaos','journey','studio'):
            raise ValueError('Unknown lab experiment')
        mode = data.get('mode','gbn')
        if mode not in MODES:
            raise ValueError('Unknown transfer mode')
        seed = int(data.get('seed') or secrets.randbits(64))
        if not 0 <= seed < 2**64:
            raise ValueError('Seed must be an unsigned 64-bit integer')
        if kind == 'journey' and self.size < 1000:
            raise ValueError('Journey demo needs a file of at least 1000 bytes')
        with self.lock:
            if self.active:
                raise ValueError('An experiment is already running')
            self.id += 1
            self.kind, self.seed, self.settings = kind, seed, sim
            self.stop_requested = False
            self.active = True
            self.start_at = time.monotonic()
            self.runs = {m: Run(m,self.start_at) for m in (MODES if kind=='battle' else (mode,))}
            self.thread = threading.Thread(target=self.worker, daemon=True)
            self.thread.start()
        return self.id

    def worker(self):
        try:
            with tempfile.TemporaryDirectory(prefix='minitcp-lab-') as tmp:
                with ThreadPoolExecutor(max_workers=len(self.runs)) as pool:
                    jobs = [pool.submit(self.one, run, Path(tmp)/mode) for mode,run in self.runs.items()]
                    for job in jobs:
                        job.result()
        finally:
            with self.lock:
                self.active = False

    def one(self, run, directory):
        rx = thread = None
        stop = threading.Event()
        try:
            directory.mkdir()
            rx = Receiver(('127.0.0.1',0),directory,
                          log=lambda msg:run.add('RECEIVER',side='receiver',message=msg),
                          observe=run.receive_observation,
                          snapshot=(lambda d:run.add('RX_STATE',side='system',state=d)) ,
                          gate=(lambda:time.monotonic()>=run.receiver_pause_until) if self.kind=='studio' else None)
            rx.out.capture = run.capture.record
            run.endpoints['receiver'] = f"{rx.sock.getsockname()[0]}:{rx.sock.getsockname()[1]}"
            run.add('SYSTEM', side='receiver', message=f"[BOOT] UDP listener bound at {run.endpoints['receiver']}")
            thread = threading.Thread(target=rx.run,args=(stop,),daemon=True)
            thread.start()
            with open_source(self.file) as src:
                with self.lock:
                    sim = self.settings
                    # Controlled loss at an early segment and the last for a readable journey.
                    count = (src.size+999)//1000
                    plan = {min(96,max(1,count//2)):'loss',count:'loss'} if self.kind=='journey' else None
                    t = Transfer(src,run.mode,sim,rx.sock.getsockname(),self.seed,
                                 plan=plan,live=run,log=run.log,observe=run.observe,cancel=lambda:self.stop_requested,
                                 snapshot=(lambda d:run.add('TX_STATE',side='system',state=d)) )
                    t.link.out.capture = run.capture.record
                    t.link.capture_fault = run.capture.fault
                    run.transfer = t
                    local = t.link.sock.getsockname()
                    run.endpoints['sender'] = f"{local[0]}:{local[1]}"
                    run.add('SYSTEM', side='sender', message=f"[BOOT] UDP socket bound at {run.endpoints['sender']}")
                    run.add('SYSTEM', side='sender', message=f"[CONNECT] Peer receiver is {run.endpoints['receiver']}")
                res = t.run()
                rates = res.rates()
                with run.lock:
                    run.result = dict(status=res.status, integrity=res.integrity, seconds=res.seconds,
                                      attempts=res.attempts, retx=res.retransmissions, fast=res.fast,
                                      timeouts=res.timeouts, received=res.received,
                                      throughput=rates[0] if rates else None, goodput=rates[1] if rates else None)
                    received_path=directory/('recv_'+src.name)
                    if received_path.is_file():
                        saved=received_path.read_bytes()
                        run.saved_data=saved
                        run.file_evidence=dict(source_sha256=src.digest,received_sha256=hashlib.sha256(saved).hexdigest(),saved_bytes=len(saved))
                    run.state = t.trace.data(compact=True)
                    run.add('SYSTEM', side='sender', message=f"[DONE] status={res.status} integrity={res.integrity} received={res.received} bytes")
                    run.add('SYSTEM', side='receiver', message=f"[APP] Receiver saved and verified {res.received} bytes")
        except Exception as exc:
            with run.lock:
                run.error = str(exc)
                run.add('SYSTEM', side='sender', message=f"[ERROR] {exc}")
        finally:
            stop.set()
            if thread:
                thread.join()
            if rx:
                rx.close()

    def select_file(self, data):
        with self.lock:
            if self.active: raise ValueError('Stop the transfer before changing files')
            if data.get('reset'):
                path=self.original_file
            else:
                name=checked_filename(data.get('name'))
                raw=base64.b64decode(data.get('base64',''),validate=True)
                if len(raw)>MAX_FILE:raise ValueError('File must be at most 2 MB')
                folder=Path(self.upload_dir.name)/secrets.token_hex(8);folder.mkdir();path=folder/name;path.write_bytes(raw)
            with open_source(path) as src:self.size=src.size
            self.file=path;self.runs={};self.id+=1;self.kind=None;self.settings=None
            for child in Path(self.upload_dir.name).iterdir():
                if child!=path.parent:shutil.rmtree(child,ignore_errors=True)
            return dict(file=self.file.name,size=self.size)

    def engineering(self, data):
        with self.lock:
            mode=data.get('mode');run=self.runs.get(mode) or next(iter(self.runs.values()),None)
            action=data.get('action','state')
            if action=='state':
                rows=[]
                for r in self.runs.values():
                    with r.lock:
                        rows.append(dict(mode=r.mode,tx=r.tx_state,rx=r.rx_state,result=r.result,file_evidence=r.file_evidence,error=r.error))
                return dict(id=self.id,file=self.file.name,size=self.size,active=self.active,kind=self.kind,runs=rows,settings=vars(self.settings) if self.settings else None)
            if not run:raise ValueError('Start a lab transfer first')
            if action=='capture':return run.capture.list(max(0,int(data.get('offset',0))))
            if action=='packet':return run.capture.detail(int(data.get('index',0)),bool(data.get('fault')))
            if action=='pcap':return dict(base64=base64.b64encode(run.capture.pcap()).decode(),name=f'minitcp-{run.mode}.pcap')
            if action=='received':
                with run.lock:
                    if run.saved_data is None:raise ValueError('No saved received file')
                    return dict(base64=base64.b64encode(run.saved_data).decode(),name='recv_'+self.file.name)
            raise ValueError('Unknown engineering action')

    def inject(self, data):
        with self.lock:
            if not self.active or self.kind!='studio': raise ValueError('Start a Studio session first')
            run=next(iter(self.runs.values()))
            if not run.transfer: raise ValueError('Waiting for sender socket')
            action=data.get('action')
            seq=data.get('seq')
            if seq is not None and (type(seq) is not int or not 1<=seq<=run.transfer.count): raise ValueError('Invalid segment number')
            duration=float(data.get('duration',0.4)); delay=float(data.get('delay',100))
            if not 0.1<=duration<=2 or not 0<=delay<=500: raise ValueError('Invalid duration or delay')
            if action=='receiver_pause':
                run.receiver_pause_until=time.monotonic()+duration
                msg=f'Receiver input paused for {duration*1000:.0f} ms'
            else:
                if action=='restore': run.receiver_pause_until=0.0
                msg=run.transfer.link.faults.inject(action,seq,duration,delay/1000)
            run.add('EVENT',side='sender',message='[GOD_MODE] '+msg)
            return {'message':msg}

    def cancel(self):
        with self.lock:
            self.stop_requested = True

    def change(self, data):
        sim = self.settings_from(data)
        with self.lock:
            if not self.active or self.kind != 'chaos':
                raise ValueError('Live changes are available only during Chaos experiments')
            if sim.delay_ms != self.settings.delay_ms:
                raise ValueError('One-way delay is fixed during a transfer; change it before starting')
            self.settings = sim
            for run in self.runs.values():
                if run.transfer:
                    run.transfer.link.faults.settings = sim
                run.add('EVENT',side='sender',message=f'[CHAOS] Live settings: loss={sim.loss:g}, corrupt={sim.corrupt:g}, reorder={sim.reorder:g}')

    def snapshot(self, offsets):
        # The nested form supports independent incremental streams for the timeline
        # and both endpoint consoles. The flat legacy form remains accepted.
        if any(k in offsets for k in ('events','sender','receiver')):
            event_offsets = offsets.get('events', {})
            sender_offsets = offsets.get('sender', {})
            receiver_offsets = offsets.get('receiver', {})
        else:
            event_offsets, sender_offsets, receiver_offsets = offsets, {}, {}
        with self.lock:
            return dict(id=self.id, active=self.active, kind=self.kind, seed=str(self.seed or 0), file=self.file.name,
                        size=self.size, settings=vars(self.settings) if self.settings else None,
                        runs=[r.snapshot(max(0,int(event_offsets.get(m,0))),
                                         max(0,int(sender_offsets.get(m,0))),
                                         max(0,int(receiver_offsets.get(m,0))))
                              for m,r in self.runs.items()])


def serve(file='sample.bin', port=0, browser=True, studio=False):
    lab = Lab(file)
    token = secrets.token_urlsafe(24)
    tests = TestCenter()
    benchmark = Benchmark()
    advanced = Advanced()
    research = Research(file)
    mission = Mission(file)
    world = World(file)
    start_lock = threading.RLock()
    shutdown = threading.Event()
    def overview():
        # Bounded summary; never copy entire payloads into persistent history.
        with lab.lock:
            lanes=[]; ev=[]
            for run in lab.runs.values():
                with run.lock:
                    lanes.append(dict(mode=run.mode,result=run.result,counters=dict(attempts=run.attempts,retx=run.retx,timeouts=run.timeouts),endpoints=dict(run.endpoints),point=run.state['points'][-1] if run.state['points'] else None,points=list(run.state['points'][-150:])))
                    if not ev:ev=list(run.events[-1000:])
            base=dict(active=lab.active,kind=lab.kind,id=lab.id,lanes=lanes,events=ev)
        summaries={}
        for name,obj in [('benchmark',benchmark),('advanced',advanced),('research',research),('world',world)]:
            st=obj.state();rows=[]
            for row in st.get('rows',[]):
                rows.append({k:v for k,v in row.items() if isinstance(v,(str,int,float,bool,type(None)))})
            summaries[name]=dict(active=st['active'],kind=st.get('kind',name),rows=rows,error=st.get('error'))
        return dict(lab=base,other=summaries,tests=tests.state(),mission_active=mission.active)
    def journal():
        last={}
        while not shutdown.wait(.35):
            try:
                o=overview();a=o['lab'];items=[('lab',a['kind'],a['active'],[dict(mode=x['mode'],**(x['result'] or {})) for x in a['lanes'] if x['result']],a['events'],a['id'])]
                for name,st in o['other'].items():items.append((name,st['kind'],st['active'],st['rows'],[],None))
                for name,kind,active,rows,events,ident in items:
                    if active:last[name]=None;continue
                    if not rows:continue
                    sig=json.dumps([kind,ident,rows],sort_keys=True)
                    if last.get(name)!=sig:mission.remember(name,kind,rows,events=events);last[name]=sig
            except Exception:continue
    threading.Thread(target=journal,daemon=True).start()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass
        def reply(self,status,body,content='application/json'):
            if not isinstance(body,bytes):
                body=json.dumps(body,allow_nan=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type',content)
            self.send_header('Cache-Control','no-store')
            self.send_header('X-Content-Type-Options','nosniff')
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def do_GET(self):
            if self.path=='/':
                self.reply(200,Path(__file__).with_name('unified.html').read_bytes(),'text/html; charset=utf-8')
            elif self.path=='/classic':
                self.reply(200,TEMPLATE.read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/engineering':
                self.reply(200,Path(__file__).with_name('engineering.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/advanced':
                self.reply(200,Path(__file__).with_name('advanced.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/research':
                self.reply(200,Path(__file__).with_name('research.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/world':
                self.reply(200,Path(__file__).with_name('world.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/mission':
                self.reply(200,Path(__file__).with_name('mission.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            elif self.path=='/studio':
                self.reply(200,Path(__file__).with_name('studio.html').read_text(encoding='utf-8').replace('__TOKEN__',token).encode(),'text/html; charset=utf-8')
            else:
                self.reply(404,{'error':'Not found'})
        def do_POST(self):
            if self.headers.get('X-Lab-Token')!=token or self.headers.get('Content-Type')!='application/json':
                self.reply(403,{'error':'Invalid local lab request'}); return
            try:
                n=int(self.headers.get('Content-Length','0'))
                if not 0<n<=(2_700_000 if self.path=='/file/select' else 100000 if self.path=='/advanced/start' else 10000): raise ValueError('Invalid request size')
                data=json.loads(self.rfile.read(n))
                if not isinstance(data,dict): raise ValueError('Invalid JSON object')
                if self.path in ('/start','/tests/start','/benchmark/start','/file/select','/advanced/start','/research/start','/mission/start','/world/start'):
                    with start_lock:
                        if lab.active or tests.active or benchmark.active or advanced.active or research.active or mission.active or world.active:raise ValueError('Another experiment or test is running')
                        if self.path=='/start':result={'id':lab.start(data)}
                        elif self.path=='/tests/start':tests.start(data.get('case'));result={'ok':True}
                        elif self.path=='/benchmark/start':benchmark.start(data);result={'ok':True}
                        elif self.path=='/advanced/start':advanced.start(data);result={'ok':True}
                        elif self.path=='/research/start':research.start(data);result={'ok':True}
                        elif self.path=='/mission/start':mission.start(data);result={'ok':True}
                        elif self.path=='/world/start':world.start(data);result={'ok':True}
                        else:result=lab.select_file(data)
                elif self.path=='/world/state':result=world.state()
                elif self.path=='/world/cancel':world.cancel();result={'ok':True}
                elif self.path=='/world/answer':result=world.submit(data)
                elif self.path=='/world/records':
                    with world.lock:result={'records':world.records}
                elif self.path=='/mission/state':result=mission.state()
                elif self.path=='/mission/overview':result=overview()
                elif self.path=='/mission/cancel':mission.cancel();result={'ok':True}
                elif self.path=='/mission/history':
                    with mission.lock:result={'history':mission.history}
                elif self.path=='/advanced/state':result=advanced.state()
                elif self.path=='/research/state':result=research.state()
                elif self.path=='/research/cancel':research.cancel();result={'ok':True}
                elif self.path=='/research/scenario/save':result=research.save_scenario(data)
                elif self.path=='/research/scenario/delete':result=research.delete_scenario(data)
                elif self.path=='/advanced/cancel':advanced.cancelled=True;result={'ok':True}
                elif self.path=='/advanced/report':
                    with start_lock:
                        if lab.active or tests.active or benchmark.active or advanced.active:raise ValueError('Wait until experiments finish before exporting')
                        evidence=lab.snapshot({})
                        with lab.lock:
                            for lane in evidence['runs']:
                                run=lab.runs[lane['mode']]
                                with run.lock: lane['points']=list(run.state.get('points',[]))
                        result={'base64':base64.b64encode(report_pdf(evidence,tests.state(),benchmark.state(),advanced.state())).decode(),'name':'minitcp-technical-report.pdf'}
                elif self.path=='/engineering/state':result=lab.engineering(data)
                elif self.path=='/benchmark/state':result=benchmark.state()
                elif self.path=='/benchmark/cancel':benchmark.cancelled=True;result={'ok':True}
                elif self.path=='/benchmark/csv':result={'text':benchmark.csv()}
                elif self.path=='/change': lab.change(data); result={'ok':True}
                elif self.path=='/cancel': lab.cancel(); result={'ok':True}
                elif self.path=='/state': result=lab.snapshot(data)
                elif self.path=='/inject': result=lab.inject(data)
                elif self.path=='/tests/state': result=tests.state()
                elif self.path=='/tests/report': result=tests.report(data.get('case'))
                else: self.reply(404,{'error':'Not found'}); return
                self.reply(200,result)
            except (ValueError,TypeError,OverflowError,OSError,binascii.Error) as exc:
                self.reply(400,{'error':str(exc)})
    with ThreadingHTTPServer(('127.0.0.1',port),Handler) as server:
        url=f'http://127.0.0.1:{server.server_port}/'
        print(f'Ultimate Network Lab: {url}',flush=True)
        print('Isolated UDP receivers start automatically. Ctrl+C closes the lab.',flush=True)
        if studio: print('The --studio option now opens the unified dashboard.',flush=True)
        if browser and not os.environ.get('MINITCP_NO_BROWSER'):
            webbrowser.open(url,new=2)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            lab.cancel()
            advanced.cancelled=True
            benchmark.cancelled=True
            research.cancel()
            mission.cancel()
            world.cancel()
            shutdown.set()
            if lab.thread:
                lab.thread.join(timeout=3)
            print('\nLab closed. Active experiments, if any, are not saved.',flush=True)

if __name__=='__main__':
    serve()
