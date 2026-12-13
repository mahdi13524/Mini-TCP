"""V11 optional experiments and evidence archive. No changes to the protocol defaults."""
import copy, hashlib, json, os, re, subprocess, sys, tempfile, threading, time
from pathlib import Path
from .channel import Impairment
from .server import Receiver
from .transfer import Transfer, open_source
from .wire import MSS, MODES
ROOT=Path(__file__).resolve().parents[1]
SUITES=[('official',['verify.py'],14),('core',['-m','unittest','-v','tests.test_protocol'],19),('ultimate',['verify_ultimate.py'],7),('studio',['verify_studio.py'],4),('engineering',['verify_engineering.py'],7),('advanced',['verify_advanced.py'],6),('research',['verify_research.py'],3),('mission',['verify_mission.py'],9),('world',['verify_world.py'],8)]

def forensic(events):
    """Correlate by sequence, never infer an unobserved recovery."""
    chains=[]
    for i,e in enumerate(events):
        if e['kind'] not in ('LOSS','CORRUPT','DROP','CORRUPTED_TX','REORDER'):continue
        seq=e.get('seq'); related=[x for x in events[i+1:] if seq is not None and x.get('seq')==seq and x['kind'] in ('FAST_RTX','TIMEOUT','RETRANSMIT','DATA_TX','ACK','RECEIVER_RX')]
        chains.append(dict(seq=seq,cause=e,follow=related[:8]))
    return chains[:100]

class Mission:
    def __init__(self,file,archive=None):
        self.file=Path(file);self.lock=threading.RLock();self.active=False;self.cancelled=False;self.kind=None;self.error=None;self.rows=[];self.events=[];self.points=[];self.total=0;self.thread=None;self.suites=[];self.logs=[];self.archive_error=None;self.trial_label=None
        self.archive=Path(archive or os.environ.get('MINITCP_MISSION_ARCHIVE') or ROOT/'mission_history.json')
        self.history=[]
        try:
            if self.archive.exists():
                v=json.loads(self.archive.read_text(encoding='utf-8'));self.history=v[-100:] if isinstance(v,list) else []
        except (OSError,ValueError) as e:self.archive_error=str(e)
    def remember(self,source,kind,rows,config=None,events=None):
        if not rows:return
        with self.lock:
            self.history.append(dict(id=f'{time.time_ns()}',time=time.strftime('%Y-%m-%d %H:%M:%S'),source=source,kind=kind,rows=copy.deepcopy(rows),config=copy.deepcopy(config or {}),events=copy.deepcopy((events or [])[-1000:])))
            self.history=self.history[-100:]
            try:
                self.archive.parent.mkdir(parents=True,exist_ok=True);p=self.archive.with_suffix('.tmp');p.write_text(json.dumps(self.history,ensure_ascii=False,allow_nan=False),encoding='utf-8');os.replace(p,self.archive);self.archive_error=None
            except (OSError,ValueError) as e:self.archive_error=str(e)
    def state(self):
        with self.lock:return copy.deepcopy(dict(active=self.active,cancelled=self.cancelled,kind=self.kind,error=self.error,rows=self.rows,events=self.events[-2000:],points=self.points[-1200:],total=self.total,suites=self.suites,logs=self.logs[-400:],history=[{k:v for k,v in x.items() if k not in ('events',)} for x in self.history],trial_label=self.trial_label,archive_error=self.archive_error,forensics=forensic(self.events)))
    def start(self,data):
        kind=data.get('kind');mode=data.get('mode','gbn');loss=float(data.get('loss',5));delay=float(data.get('delay',8));lesson=data.get('lesson','handshake')
        if kind=='optimize' and mode not in ('gbn','sr'):raise ValueError('Optimization requires GBN or SR')
        if kind not in ('optimize','tournament','heatmap','demo','academy','regression') or mode not in MODES or not 0<=loss<=20 or not 0<=delay<=50 or lesson not in ('handshake','checksum','rto','gbn','sr','reno','flow'):raise ValueError('Invalid mission configuration')
        with self.lock:
            if self.active:raise ValueError('Mission already active')
            self.active=True;self.cancelled=False;self.kind=kind;self.error=None;self.rows=[];self.events=[];self.points=[];self.suites=[];self.logs=[];self.total=0;self.trial_label=None
            self.thread=threading.Thread(target=self.worker,args=(kind,mode,loss,delay,lesson),daemon=True);self.thread.start()
    def cancel(self):
        with self.lock:self.cancelled=True
    def trial(self,mode,loss,delay,label,seed=2026,cwnd=1,threshold=16,floor=None,plan=None,flow=None,corrupt=0):
        raw=self.file.read_bytes()[:24000];start=time.monotonic();events=[];stop=threading.Event()
        with self.lock:self.events=events;self.points=[];self.trial_label=label
        def add(kind,seq=None,**extra):
            with self.lock:
                if len(events)<5000:events.append(dict(t=round(time.monotonic()-start,6),kind=kind,seq=seq,**extra))
        def obs(action,p,seq,attempt,delay):
            from .wire import relative
            add(action,seq if seq is not None else (relative(p.ack,t.client) if action=='RX' else None),flags=p.flags,attempt=attempt,side='sender',length=len(p.payload))
        def log_event(m):
            k=re.match(r'\[([^]]+)\]',m);q=re.search(r'Seq #(\d+)',m);add(k[1] if k else 'EVENT',int(q[1]) if q else None,message=m,side='sender')
        with tempfile.TemporaryDirectory(prefix='minitcp-mission-') as tmp:
            root=Path(tmp);src=root/'mission.bin';src.write_bytes(raw);dest=root/'received';dest.mkdir();rx=Receiver(('127.0.0.1',0),dest,log=lambda m:add('RECEIVER',message=m,side='receiver'));th=threading.Thread(target=rx.run,args=(stop,),daemon=True);th.start()
            try:
                with open_source(src) as source:
                    t=Transfer(source,mode,Impairment.parse(loss/100,corrupt/100,delay,0),rx.sock.getsockname(),seed,plan=plan,flow=flow,log=lambda m: log_event(m),observe=obs,cancel=lambda:self.cancelled)
                    t.cc.cwnd=cwnd*MSS;t.cc.threshold=threshold*MSS
                    if floor is not None:t.rtt.timer_floor=max(floor/1000,2*delay/1000+.04)
                    m=t.run();trace=t.trace.data();rates=m.rates();saved=dest/'recv_mission.bin';actual=saved.read_bytes() if saved.exists() else None
                row=dict(label=label,mode=mode,loss=loss,delay=delay,seed=seed,cwnd=cwnd,ssthresh=threshold,timer_floor_ms=floor,status=m.status,integrity=m.integrity,verified=actual==raw,received=m.received,seconds=m.seconds,goodput=rates[1] if rates else None,retx=m.retransmissions,timeouts=m.timeouts,fast=m.fast)
                with self.lock:self.events=events;self.points=trace['points'];self.rows.append(row)
                return row
            finally:stop.set();th.join();rx.close()
    def worker(self,kind,mode,loss,delay,lesson):
        try:
            if kind=='regression':self.regression();return
            if kind=='optimize':
                self.total=8
                for c,h,f in [(1,16,65),(2,16,65),(4,16,65),(4,32,100)]:
                    for seed in (2026,2027):
                        if self.cancelled:return
                        self.trial(mode,loss,delay,f'cwnd {c} / threshold {h} / floor {f}',seed,c,h,f)
            elif kind in ('tournament','heatmap'):
                modes=list(MODES) if kind=='tournament' else [mode];losses=[0,5,10];delays=[delay] if kind=='tournament' else [0,10,25];self.total=len(modes)*len(losses)*len(delays)
                for d in delays:
                    for l in losses:
                        for m in modes:
                            if self.cancelled:return
                            self.trial(m,l,d,f'{m} · {l}% · {d} ms')
            elif kind=='demo':
                self.total=4
                for m,l,p,label in [('raw',0,{3:'loss'},'Raw UDP: missing segment'),('gbn',0,None,'Clean GBN'),('gbn',0,{12:'loss',24:'loss'},'Reno recovery'),('sr',0,{12:'loss'},'Selective Repeat')]:
                    if self.cancelled:return
                    self.trial(m,l,delay,label,plan=p)
            else:
                self.total=1
                settings={'handshake':('gbn',None,None),'checksum':('stop_and_wait',{3:'corrupt'},None),'rto':('stop_and_wait',{3:'loss'},None),'gbn':('gbn',{12:'loss'},None),'sr':('sr',{12:'loss'},None),'reno':('gbn',{12:'loss',24:'loss'},None),'flow':('gbn',None,(3000,120))}
                m,p,f=settings[lesson];self.trial(m,0,delay,lesson,plan=p,flow=f)
        except Exception as e:
            with self.lock:self.error=str(e)
        finally:
            with self.lock:
                if self.rows:self.remember('mission',kind,self.rows,dict(mode=mode,loss=loss,delay=delay,lesson=lesson,cancelled=self.cancelled),self.events)
                self.active=False
    def regression(self):
        self.total=sum(s[2] for s in SUITES)
        for name,args,count in SUITES:
            if self.cancelled:break
            with self.lock:self.suites.append(dict(name=name,status='RUNNING',expected=count,passed=0))
            command=[sys.executable,'-u']+([str(ROOT/args[0])]+args[1:] if args[0].endswith('.py') else args)
            with tempfile.TemporaryDirectory(prefix='minitcp-regression-') as tmp:
                # unittest requires project on import path; each verifier isolates UDP ports.
                env=dict(os.environ,PYTHONPATH=str(ROOT)+os.pathsep+os.environ.get('PYTHONPATH',''),MINITCP_NO_BROWSER='1',PYTHONIOENCODING='utf-8',PYTHONDONTWRITEBYTECODE='1',MINITCP_MISSION_ARCHIVE=str(Path(tmp)/'child_history.json'),MINITCP_WORLD_ARCHIVE=str(Path(tmp)/'flight.json'))
                with tempfile.TemporaryFile(mode='w+b') as out:
                    proc=subprocess.Popen(command,cwd=tmp,env=env,stdout=out,stderr=subprocess.STDOUT)
                    try:code=proc.wait(timeout=300)
                    except subprocess.TimeoutExpired:proc.kill();proc.wait();code=-1
                    out.seek(0);log=out.read().decode('utf-8','replace')
                passed=count if code==0 else (len(re.findall(r'^PASS (?:T\d+|B\d+)\s*$',log,re.M)) if name=='official' else 0)
                with self.lock:
                    self.logs.extend((f'=== {name} ===\n'+log).splitlines());self.suites[-1].update(status='PASS' if code==0 else 'FAIL',passed=passed,exit=code,output=log[-25000:]);self.rows.append(dict(label=name,status='PASS' if code==0 else 'FAIL',passed=passed,expected=count))
