"""Optional V12 loopback routing, traffic experiments and bounded flight recorder.
The original sender/receiver and acceptance protocol are not modified.
"""
import collections, copy, hashlib, json, os, random, select, tempfile, threading, time
from pathlib import Path
from .channel import udp_socket, Impairment
from .server import Receiver
from .transfer import Transfer, open_source
from .wire import Packet, DATA, ACK, SACK, relative, HEADER
ROOT=Path(__file__).resolve().parents[1]
MODES=('gbn','sr','stop_and_wait')

class Paths:
    """Stable endpoint gateways, two actual UDP relay sockets, shared forward queue.
    Internal routing tags are removed before delivery to the unmodified receiver.
    The configured failover detector is a lab fault timer, not a routing protocol.
    """
    def __init__(self,owner,target,kind,rate,traffic,priority):
        self.owner=owner;self.target=target;self.kind=kind;self.rate=rate*1024;self.traffic=traffic;self.priority=priority
        self.socks=[udp_socket() for _ in range(6)]
        for s in self.socks:s.bind(('127.0.0.1',0))
        self.front,self.back,self.a,self.b,self.generator,self.sink=self.socks
        self.addr=self.front.getsockname();self.peer=None;self.stop=threading.Event();self.thread=threading.Thread(target=self.run,daemon=True)
        self.queue=collections.deque();self.bgqueue=collections.deque();self.next_send=0;self.next_bg=0;self.bg_start=None;self.failed=None;self.switched=False;self.round=0;self.data_count=0;self.isn=None;self.error=None
        self.stats=dict(receiver_port=target[1],sender_port=None,path_a=0,path_b=0,reverse_a=0,reverse_b=0,dropped=0,background_sent=0,background_received=0,background_dropped=0,foreground_wait_ms=0.,foreground_count=0,background_wait_ms=0.,background_count=0,queue_peak=0,switches=0,ports=[s.getsockname()[1] for s in self.socks])
    def start(self):self.thread.start()
    def close(self):
        self.stop.set();self.thread.join(3)
        for s in self.socks:s.close()
    def emit(self,kind,**kw):self.owner.event(kind,**kw)
    def queue_packet(self,b,bg=False):
        q=self.bgqueue if self.priority and bg else self.queue
        if len(self.queue)+len(self.bgqueue)>=48:
            if bg:self.stats['background_dropped']+=1
            else:self.stats['dropped']+=1;self.emit('DROP',path='queue')
            return
        q.append((time.monotonic(),b,bg));self.stats['queue_peak']=max(self.stats['queue_peak'],len(self.queue)+len(self.bgqueue))
    def dispatch(self,now):
        if now<self.next_send or not (self.queue or self.bgqueue):return
        at,b,bg=(self.queue or self.bgqueue).popleft();self.next_send=now+len(b)/self.rate
        key='background' if bg else 'foreground';self.stats[key+'_wait_ms']+=(now-at)*1000;self.stats[key+'_count']+=1
        path=0;seq=None;is_data=False
        if not bg:
            # Forward corrupted bytes unchanged; the actual receiver validates checksum.
            raw_seq,_,flags,_,_,_=HEADER.unpack_from(b);is_data=flags==DATA
            if flags==1:self.isn=raw_seq
            if is_data:
                self.data_count+=1;seq=relative(raw_seq,self.isn) if self.isn is not None else raw_seq
                if self.kind=='failover' and self.failed is None and self.data_count>=8:
                    self.failed=now;self.emit('PATH_DOWN',path='A',seq=seq)
                if self.kind=='multipath':path=self.round%2;self.round+=1
        if self.failed is not None:
            if now-self.failed>=.12:
                if not self.switched:self.switched=True;self.stats['switches']+=1;self.emit('FAILOVER',path='B',detection_ms=round((now-self.failed)*1000,2))
                path=1
            else:
                self.stats['dropped']+=1;self.emit('DROP',path='A',seq=seq);return
        self.front.sendto((b'B' if bg else b'F')+b,(self.a,self.b)[path].getsockname())
        self.stats['path_'+('a' if path==0 else 'b')]+=1
        self.emit('BACKGROUND' if bg else 'DATA' if is_data else 'CONTROL',path='AB'[path],seq=seq,queue=len(self.queue)+len(self.bgqueue),length=len(b))
    def run(self):
        try:
            while not self.stop.is_set():
                now=time.monotonic()
                if self.traffic and self.bg_start is not None and now-self.bg_start<1.6 and now>=self.next_bg:
                    self.generator.sendto(b'X'*800,self.addr);self.stats['background_sent']+=1;self.next_bg=now+1/self.traffic
                self.dispatch(now)
                for s in select.select([self.front,self.back,self.a,self.b,self.sink],[],[],.001)[0]:
                    for _ in range(32):
                        try:b,peer=s.recvfrom(65535)
                        except (BlockingIOError,ConnectionResetError):break
                        if s is self.front:
                            if peer in (self.a.getsockname(),self.b.getsockname()):
                                if self.peer:self.front.sendto(b,self.peer)
                            elif peer==self.generator.getsockname():self.queue_packet(b,True)
                            else:
                                if self.peer is None:self.peer=peer;self.stats['sender_port']=peer[1]
                                if peer==self.peer:
                                    if self.bg_start is None:self.bg_start=now
                                    self.queue_packet(b)
                        elif s in (self.a,self.b):
                            if peer==self.front.getsockname():s.sendto(b,self.back.getsockname())
                            elif peer==self.back.getsockname():s.sendto(b,self.front.getsockname())
                        elif s is self.back:
                            if peer==self.target:
                                path=1 if self.switched else 0
                                self.back.sendto(b,(self.a,self.b)[path].getsockname());self.stats['reverse_'+('a' if path==0 else 'b')]+=1
                                p=Packet.decode(b);self.emit('ACK' if p.flags in (ACK,ACK|SACK) else 'RETURN',path='AB'[path],seq=relative(p.ack,self.isn) if self.isn is not None else None,length=len(b))
                            elif peer in (self.a.getsockname(),self.b.getsockname()):
                                self.back.sendto(b[1:],self.sink.getsockname() if b[:1]==b'B' else self.target)
                        elif s is self.sink:self.stats['background_received']+=1
                with self.owner.lock:self.owner.link=dict(self.stats,queue=len(self.queue)+len(self.bgqueue),route='B' if self.switched else 'A')
        except Exception as e:self.error=str(e);self.emit('ERROR',message=str(e))

class World:
    def __init__(self,file,archive=None):
        self.file=Path(file);self.archive=Path(archive or os.environ.get('MINITCP_WORLD_ARCHIVE') or ROOT/'flight_records.json');self.lock=threading.RLock();self.active=False;self.cancelled=False;self.kind=None;self.error=None;self.rows=[];self.events=[];self.link={};self.records=[];self.thread=None;self.answer=None;self.score=0;self.question=None;self.feedback=None;self.started=0;self.serial=0
        try:
            v=json.loads(self.archive.read_text(encoding='utf-8'));self.records=v[-30:] if isinstance(v,list) else []
        except (OSError,ValueError):pass
    def event(self,kind,**kw):
        with self.lock:
            self.serial+=1;self.events.append(dict(id=self.serial,t=round(time.monotonic()-self.started,6),kind=kind,**kw));self.events=self.events[-3000:]
    def state(self):
        with self.lock:return copy.deepcopy(dict(active=self.active,cancelled=self.cancelled,kind=self.kind,error=self.error,rows=self.rows,events=self.events[-1000:],link=self.link,question=self.question,score=self.score,feedback=self.feedback,records=[{k:v for k,v in x.items() if k!='events'} for x in self.records]))
    def save(self):
        with self.lock:
            self.records.append(dict(id=str(time.time_ns()),time=time.strftime('%Y-%m-%d %H:%M:%S'),kind=self.kind,rows=copy.deepcopy(self.rows),events=copy.deepcopy(self.events),link=copy.deepcopy(self.link),cancelled=self.cancelled,error=self.error));self.records=self.records[-30:]
            self.archive.parent.mkdir(parents=True,exist_ok=True);p=self.archive.with_suffix('.tmp');p.write_text(json.dumps(self.records,allow_nan=False),encoding='utf-8');os.replace(p,self.archive)
    def start(self,d):
        kind=d.get('kind');mode=d.get('mode','sr');rate=float(d.get('rate',160));traffic=int(d.get('traffic',140));loss=float(d.get('loss',5));delay=float(d.get('delay',8));difficulty=d.get('difficulty','basic')
        if kind not in ('failover','multipath','adaptive','traffic','qos','detective','world') or mode not in MODES or not 64<=rate<=1000 or not 0<=traffic<=300 or not 0<=loss<=20 or not 0<=delay<=30 or difficulty not in ('basic','advanced'):raise ValueError('Invalid world experiment settings')
        if kind in ('failover','detective') and self.file.stat().st_size<8000:raise ValueError('This scenario needs at least eight segments; use the bundled sample.bin')
        with self.lock:
            if self.active:raise ValueError('World experiment already running')
            self.active=True;self.cancelled=False;self.kind=kind;self.error=None;self.rows=[];self.events=[];self.link={};self.question=None;self.answer=None;self.feedback=None;self.started=time.monotonic()
            self.thread=threading.Thread(target=self.worker,args=(kind,mode,rate,traffic,loss,delay,difficulty),daemon=True);self.thread.start()
    def cancel(self):self.cancelled=True
    def submit(self,d):
        with self.lock:
            if self.active or self.answer is None or self.feedback is not None:raise ValueError('No unanswered challenge')
            correct=d.get('answer')==self.answer;self.score+=int(correct);self.feedback=dict(correct=correct,answer=self.answer,explanation='The recorded sender log identifies the first injected channel fault. The unmodified protocol handles the fault.');return self.feedback
    def trial(self,mode,kind,rate,traffic=0,priority=False,loss=0,delay=0,plan=None,label=None):
        raw=self.file.read_bytes()[:32000];stop=threading.Event();route=None
        with tempfile.TemporaryDirectory(prefix='minitcp-world-') as tmp:
            root=Path(tmp);src=root/'world.bin';src.write_bytes(raw);dest=root/'received';dest.mkdir();rx=Receiver(('127.0.0.1',0),dest,log=lambda m:None);th=threading.Thread(target=rx.run,args=(stop,),daemon=True);th.start()
            try:
                route=Paths(self,rx.sock.getsockname(),kind,rate,traffic,priority);route.start()
                with open_source(src) as source:
                    def log(m):self.event('PROTOCOL',message=m)
                    t=Transfer(source,mode,Impairment.parse(loss/100,0,delay,0),route.addr,2026,plan=plan,log=log,cancel=lambda:self.cancelled);t.rtt.timer_floor=max(.25,2*delay/1000+.10);m=t.run();rates=m.rates();actual=dest/'recv_world.bin';saved=actual.read_bytes() if actual.exists() else None
                route.close()
                if route.error:raise RuntimeError(route.error)
                st=dict(route.stats);row=dict(label=label or kind,mode=mode,status=m.status,integrity=m.integrity,verified=saved==raw,received=m.received,seconds=m.seconds,goodput=rates[1] if rates else None,retx=m.retransmissions,timeouts=m.timeouts,sha256=hashlib.sha256(saved).hexdigest() if saved is not None else None,**st)
                row['mean_foreground_wait_ms']=round(st['foreground_wait_ms']/max(1,st['foreground_count']),3);row['mean_background_wait_ms']=round(st['background_wait_ms']/max(1,st['background_count']),3)
                with self.lock:self.rows.append(row);self.link=dict(st,queue=0,route='B' if route.switched else 'A')
                return row
            finally:
                if route and route.thread.is_alive():route.close()
                stop.set();th.join();rx.close()
    def worker(self,kind,mode,rate,traffic,loss,delay,difficulty):
        try:
            if kind=='adaptive':
                for m in MODES:
                    if self.cancelled:return
                    self.trial(m,'world',rate,loss=loss,delay=delay,label='Probe '+m)
                good=[r for r in self.rows if r['verified'] and r['status']=='OK']
                if good and not self.cancelled:
                    best=max(good,key=lambda r:r['goodput'] or 0);self.trial(best['mode'],'world',rate,loss=loss,delay=delay,label='Selected '+best['mode'])
            elif kind=='qos':
                for priority in (False,True):
                    if self.cancelled:return
                    self.trial(mode,'world',rate,traffic,priority,label='Priority' if priority else 'FIFO')
            elif kind=='detective':
                fault=random.choice(['loss','corrupt','reorder'] if difficulty=='advanced' else ['loss','corrupt']);r=self.trial(mode,'world',rate,plan={8:fault},label='Mystery transfer');self.answer=fault;self.question='Which channel fault was injected at segment 8?';self.feedback=None
            else:self.trial(mode,kind,rate,traffic if kind=='traffic' else 0)
        except Exception as e:self.error=str(e)
        finally:
            try:self.save()
            except (OSError,ValueError) as e:self.error=str(e)
            with self.lock:self.active=False
