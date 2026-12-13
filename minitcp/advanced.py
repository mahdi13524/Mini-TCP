"""Optional V9 experiments. Only private loopback endpoints; core UDP protocol unchanged."""
import base64, hashlib, io, random, select, socket, threading, time, tempfile, math
from pathlib import Path
from .wire import Packet, DATA, MASK, MSS
from .channel import Outbox, Impairment, udp_socket
from .transfer import Transfer, open_source
from .server import Receiver


def digest(data): return hashlib.sha256(data).hexdigest()

class Relay:
    """One bidirectional UDP relay per configured link, preserving source identity."""
    def __init__(self, owner, index, config, target, attack=None):
        self.owner,self.index,self.config,self.target,self.attack=owner,index,config,target,attack
        self.sock=udp_socket();self.sock.bind(('127.0.0.1',0));self.addr=self.sock.getsockname()
        self.out=Outbox(self.sock);self.peer=None;self.stop=threading.Event();self.injected=False
        self.rng=random.Random(owner.seed+index);self.thread=threading.Thread(target=self.run,daemon=True)
        self.stats=dict(port=self.addr[1],forward=0,reverse=0,loss=0,corrupt=0,injected=0)
        self.out.capture=self.sent
    def sent(self,b,src,dst):
        direction='reverse' if dst==self.peer else 'forward'
        with self.owner.lock:
            self.stats[direction]+=1;self.owner.events.append(dict(link=self.index,direction=direction,length=len(b),t=round(time.monotonic()-self.owner.started,4)))
            if len(self.owner.events)>600:self.owner.events=self.owner.events[-600:]
    def start(self):self.thread.start()
    def close(self):self.stop.set();self.thread.join();self.sock.close()
    def run(self):
        try:
            while not self.stop.is_set():
                self.out.flush();wait=max(0,min(.025,self.out.deadline-time.monotonic()))
                if not select.select([self.sock],[],[],wait)[0]:continue
                for _ in range(64):
                    try:b,peer=self.sock.recvfrom(65535)
                    except (BlockingIOError,ConnectionResetError):break
                    delay=self.config['delay']/1000
                    if peer==self.target:
                        if self.peer:self.out.put(b,self.peer,delay)
                        continue
                    if self.peer is None:self.peer=peer
                    if peer!=self.peer:continue
                    try:p=Packet.decode(b)
                    except ValueError:p=None
                    if p and p.flags==DATA:
                        if self.attack and not self.injected:
                            self.injected=True
                            # Only this internal relay can exercise its own receiver.
                            if self.attack=='duplicate':extra=b
                            elif self.attack=='checksum':extra=b[:-1]+bytes([b[-1]^1])
                            elif self.attack=='sequence':extra=Packet((p.seq+100000)&MASK,p.ack,DATA,p.window,p.payload).encode()
                            else:extra=b[:5]
                            self.out.put(b,self.target,delay);self.out.put(extra,self.target,delay+.001)
                            with self.owner.lock:self.stats['injected']+=1
                            continue
                        if self.rng.random()<self.config['loss']/100:
                            with self.owner.lock:self.stats['loss']+=1
                            continue
                        if self.rng.random()<self.config['corrupt']/100:
                            b=b[:-1]+bytes([b[-1]^1])
                            with self.owner.lock:self.stats['corrupt']+=1
                    self.out.put(b,self.target,delay)
        except Exception as e:
            with self.owner.lock:self.owner.relay_errors.append(str(e))

class Advanced:
    def __init__(self):
        self.lock=threading.RLock();self.active=False;self.kind=None;self.rows=[];self.events=[];self.relays=[];self.logs=[];self.relay_errors=[];self.error=None;self.cancelled=False;self.config={};self.seed=2026;self.started=0;self.thread=None;self.image=None;self.endpoints={}
    def start(self,data):
        kind=data.get('kind');mode=data.get('mode','gbn');seed=int(data.get('seed',2026))
        if kind not in ('defense','topology','visual','showdown') or mode not in ('raw','gbn','sr','stop_and_wait') or not 0<=seed<2**64:raise ValueError('Invalid advanced experiment')
        links=data.get('links',[dict(delay=5,loss=0,corrupt=0)])
        if not isinstance(links,list) or not 1<=len(links)<=5:raise ValueError('Choose 1–5 relay links')
        links=[{k:float(x.get(k,0)) for k in ('delay','loss','corrupt')} for x in links]
        if any(not (0<=x['delay']<=40 and 0<=x['loss']<=20 and 0<=x['corrupt']<=20) for x in links):raise ValueError('Per relay: delay 0–40 ms, faults 0–20%')
        loss=float(data.get('loss',10));delay=float(data.get('delay',2))
        if not 0<=loss<=30 or not 0<=delay<=20:raise ValueError('Invalid visual settings')
        image=None
        if kind=='visual':
            w,h=int(data.get('width',96)),int(data.get('height',64))
            if not 1<=w<=128 or not 1<=h<=128:raise ValueError('Image limit 128x128')
            if data.get('rgb'):raw=base64.b64decode(data['rgb'],validate=True)
            else:raw=bytes(v for y in range(h) for x in range(w) for v in ((x*255//max(1,w-1)),(y*255//max(1,h-1)),((x//8+y//8)%2)*160+55))
            if len(raw)!=w*h*3:raise ValueError('Invalid RGB data')
            image=dict(width=w,height=h,rgb=base64.b64encode(raw).decode());payload=raw
        else:payload=(Path(__file__).resolve().parents[1]/'sample.bin').read_bytes()[:(512000 if kind=='showdown' else 24000)]
        with self.lock:
            if self.active:raise ValueError('Advanced experiment already running')
            self.active=True;self.kind=kind;self.rows=[];self.events=[];self.relays=[];self.logs=[];self.relay_errors=[];self.error=None;self.cancelled=False;self.seed=seed;self.started=time.monotonic();self.image=image;self.endpoints={}
            self.config=dict(mode=mode,seed=str(seed),links=links if kind=='topology' else [],loss=loss if kind=='visual' else 0,delay=delay if kind=='visual' else 0,size=len(payload))
            self.thread=threading.Thread(target=self.worker,args=(kind,payload,mode,links,loss,delay),daemon=True);self.thread.start()
    def log(self,msg):
        with self.lock:self.logs.append(msg);self.logs=self.logs[-1200:]
    def udp(self,root,payload,mode,links=None,attack=None,loss=0,delay=0):
        folder=Path(tempfile.mkdtemp(dir=root));src=folder/'experiment.bin';src.write_bytes(payload);dest=folder/'received';dest.mkdir()
        stop=threading.Event();accepted=set();observations=[];logs=[];relays=[];rx=None;th=None
        def snapshot(x):
            observations.append(dict(x));
            if x['accepted']:accepted.add(x['seq'])
        def log(msg):logs.append(msg);self.log(msg)
        try:
            rx=Receiver(('127.0.0.1',0),dest,log=log,snapshot=snapshot);th=threading.Thread(target=rx.run,args=(stop,),daemon=True);th.start()
            peer=rx.sock.getsockname()
            if links:
                for i,c in reversed(list(enumerate(links))):
                    r=Relay(self,i,c,peer,attack if i==len(links)-1 else None);relays.insert(0,r);peer=r.addr
                with self.lock:self.relays=relays
                for r in relays:r.start()
            with open_source(src) as source:
                t=Transfer(source,mode,Impairment.parse(loss/100,0,delay,0),peer,self.seed,log=log,cancel=lambda:self.cancelled)
                if links:t.rtt.timer_floor=max(t.rtt.timer_floor,2*sum(x['delay'] for x in links)/1000+.085)
                with self.lock:self.endpoints=dict(sender=t.link.sock.getsockname()[1],receiver=rx.sock.getsockname()[1])
                at=time.monotonic();m=t.run();wall=time.monotonic()-at;rates=m.rates();points=t.trace.data(compact=True)['points']
            target=dest/'recv_experiment.bin';saved=target.read_bytes() if target.exists() else None
            row=dict(mode=mode,status=m.status,integrity=m.integrity,seconds=m.seconds,wall=wall,received=len(saved) if saved is not None else None,sha256=digest(saved) if saved is not None else None,source_sha256=digest(payload),retx=m.retransmissions,timeouts=m.timeouts,goodput=rates[1] if rates else None,points=points,accepted=sorted(accepted),links=[dict(r.stats) for r in relays],logs=logs[-40:])
            if attack:
                injected=sum(r.stats['injected'] for r in relays)
                evidence={'duplicate':any(o['duplicate'] for o in observations),'checksum':any('[CKSUM_ERR]' in l for l in logs),'sequence':any(o['seq']>math.ceil(len(payload)/MSS) and not o['accepted'] for o in observations),'malformed':bool(injected and len(accepted)==math.ceil(len(payload)/MSS))}[attack]
                row.update(scenario=attack,injected=injected,evidence=evidence,verdict='PASS' if injected==1 and evidence and saved==payload and m.status=='OK' else 'FAIL')
            if self.kind=='visual' and saved is not None:
                # Raw stores valid chunks compactly in sequence order. Reinsert only actual saved bytes at their known offsets.
                raster=bytearray(len(payload));mask=bytearray(len(payload));offset=0
                for seq in sorted(accepted):
                    start=(seq-1)*MSS;n=min(MSS,len(payload)-start);part=saved[offset:offset+n];raster[start:start+len(part)]=part;mask[start:start+len(part)]=b'\1'*len(part);offset+=len(part)
                row.update(rgb=base64.b64encode(raster).decode(),mask=base64.b64encode(mask).decode(),mapped_bytes=offset,missing=math.ceil(len(payload)/MSS)-len(accepted))
            return row
        finally:
            for r in relays:r.close()
            stop.set()
            if th:th.join()
            if rx:rx.close()
    def tcp(self,payload):
        # Optional OS TCP baseline only; no faults and no effect on mandatory UDP code.
        received=[];errors=[]
        with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1',0));listener.listen(1);listener.settimeout(5)
            def read():
                try:
                    with listener.accept()[0] as c:
                        c.settimeout(5)
                        while True:
                            b=c.recv(65536)
                            if not b:break
                            received.append(b)
                        c.sendall(hashlib.sha256(b''.join(received)).digest())
                except OSError as e:errors.append(str(e))
            th=threading.Thread(target=read,daemon=True);th.start();at=time.monotonic()
            try:
                with socket.create_connection(listener.getsockname(),timeout=5) as client:
                    client.sendall(payload);client.shutdown(socket.SHUT_WR);reply=b''
                    while len(reply)<32:
                        part=client.recv(32-len(reply))
                        if not part:break
                        reply+=part
            finally:th.join(timeout=6)
            wall=time.monotonic()-at;saved=b''.join(received);ok=not errors and saved==payload and reply==hashlib.sha256(payload).digest()
            return dict(mode='os_tcp',status='OK' if ok else 'CONNECTION_ERROR',integrity='MATCH' if ok else 'MISMATCH',wall=wall,seconds=None,received=len(saved),sha256=digest(saved),source_sha256=digest(payload),retx=None,timeouts=None,goodput=None)
    def worker(self,kind,payload,mode,links,loss,delay):
        try:
            with tempfile.TemporaryDirectory(prefix='minitcp-v9-') as tmp:
                if kind=='topology':jobs=[lambda:self.udp(tmp,payload,mode,links=links)]
                elif kind=='defense':jobs=[lambda a=a:self.udp(tmp,payload,'gbn',links=[dict(delay=2,loss=0,corrupt=0)],attack=a) for a in ('duplicate','checksum','sequence','malformed')]
                elif kind=='visual':jobs=[lambda m=m:self.udp(tmp,payload,m,loss=loss,delay=delay) for m in ('raw','stop_and_wait','gbn','sr')]
                else:jobs=[lambda:self.tcp(payload),lambda:self.udp(tmp,payload,'gbn'),lambda:self.udp(tmp,payload,'sr')]
                for job in jobs:
                    if self.cancelled:break
                    row=job()
                    with self.lock:self.rows.append(row)
        except Exception as e:
            with self.lock:self.error=str(e)
        finally:
            with self.lock:self.active=False
    def state(self):
        with self.lock:return dict(active=self.active,kind=self.kind,rows=list(self.rows),events=list(self.events),links=[dict(r.stats) for r in self.relays],logs=self.logs[-100:],error=self.error,relay_errors=list(self.relay_errors),cancelled=self.cancelled,config=dict(self.config),image=self.image,endpoints=dict(self.endpoints))


def report_pdf(lab,tests,benchmark,advanced):
    """Export measured results; never promote an unrun test to PASS."""
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_pdf import PdfPages
    from datetime import datetime, timezone
    output=io.BytesIO()
    with PdfPages(output) as pdf:
        fig=Figure(figsize=(8.27,11.69),facecolor='white');fig.text(.08,.94,'MINI-TCP  /  TECHNICAL REPORT',fontsize=20,color='#12314a',weight='bold');fig.text(.08,.91,datetime.now(timezone.utc).isoformat(timespec='seconds'),fontsize=10,color='#536777')
        lines=['Measured local laboratory results only. Rates depend on host and scheduling.', 'Current experiment: '+str(advanced.get('kind') or 'not run'), 'Parameters: '+str({k:v for k,v in advanced.get('config',{}).items() if k!='links'}), '']
        for r in advanced.get('rows',[]):
            lines.append(f"{r.get('scenario',r['mode'])}: {r['status']} / {r['integrity']}  |  {r.get('received')} B  |  {r.get('wall',0):.3f} s wall")
            if r.get('verdict'):lines.append('  Controlled receiver robustness: '+r['verdict'])
        if advanced.get('error'):lines.append('Advanced error: '+advanced['error'][:100])
        lines+=['','Official test center (current session):', '  '+'  '.join(f'{k}:{v}' for k,v in tests.get('results',{}).items()) if tests.get('results') else '  No acceptance tests run in this session.', '', 'Current original lab session:', '  File: '+str(lab.get('file','-'))+' | Bytes: '+str(lab.get('size','-')), '  Settings: '+str(lab.get('settings') or {})]
        for r in lab.get('runs',[]):
            m=r.get('result') or {};lines.append(f"  {r.get('mode')}: {m.get('status','not complete')} / {m.get('integrity','-')} | Goodput {m.get('goodput','-')} KiB/s")
        lines += ['',f"Benchmark: {len(benchmark.get('rows',[]))} recorded trials.", 'OS TCP baseline: loopback only; application wall time, not wire overhead.', 'Relay impairments apply to DATA; delay applies in both directions.', 'Unrun or incomplete experiments are not certified.']
        import textwrap
        wrapped=[s for line in lines for s in (textwrap.wrap(line,90) or [''])];fig.text(.08,.87,'\n'.join(wrapped),va='top',fontsize=9,linespacing=1.45,family='monospace',color='#17354b');pdf.savefig(fig)
        fig=Figure(figsize=(8.27,11.69));fig.suptitle('Measured transport performance',fontsize=18,color='#12314a');ax,ax2,ax3=fig.subplots(3,1);rows=advanced.get('rows',[]);lanes=lab.get('runs',[])
        for r in rows:
            p=r.get('points',[])
            if p and r['mode'] in ('gbn','sr'):ax.plot([x[0] for x in p],[x[1]/1000 for x in p],label='Advanced '+r.get('scenario',r['mode']))
        for r in lanes:
            p=r.get('points',[])
            if p and r['mode'] in ('gbn','sr'):
                ax.plot([x[0] for x in p],[x[1]/1000 for x in p],label='Lab '+r['mode'])
                ax.plot([x[0] for x in p],[x[2]/1000 for x in p],':',alpha=.6,label='Threshold '+r['mode'])
        ax.set(title='Congestion window and threshold (recorded samples)',xlabel='Seconds',ylabel='MSS');ax.grid(alpha=.2)
        if ax.lines:ax.legend(fontsize=8)
        else:ax.text(.5,.5,'No congestion samples',ha='center',transform=ax.transAxes)
        if rows:ax2.bar([r.get('scenario',r['mode']) for r in rows],[r.get('wall',0) for r in rows],color='#147b87');ax2.tick_params(axis='x',rotation=20)
        else:ax2.text(.5,.5,'No advanced experiment completed',ha='center',transform=ax2.transAxes)
        ax2.set(title='End-to-end wall time (advanced)',ylabel='Seconds');ax2.grid(axis='y',alpha=.2)
        rate_rows=[(r.get('scenario',r['mode']),r['goodput']) for r in rows if r.get('goodput') is not None]+[(r['mode']+' (lab)',r['result']['goodput']) for r in lanes if (r.get('result') or {}).get('goodput') is not None]
        if rate_rows:ax3.bar([x[0] for x in rate_rows],[x[1] for x in rate_rows],color='#426887');ax3.tick_params(axis='x',rotation=20)
        else:ax3.text(.5,.5,'No measured Mini-TCP goodput',ha='center',transform=ax3.transAxes)
        ax3.set(title='Measured Mini-TCP goodput',ylabel='KiB/s');ax3.grid(axis='y',alpha=.2);fig.tight_layout(rect=(.05,.05,.95,.94));pdf.savefig(fig)
        if advanced.get('config',{}).get('links') or benchmark.get('rows'):
            fig=Figure(figsize=(8.27,11.69));fig.suptitle('Topology and benchmark evidence',fontsize=18);ax,bx=fig.subplots(2,1);links=advanced.get('config',{}).get('links',[])
            if links:
                n=len(links);ax.plot(range(n+2),[0]*(n+2),'-o',color='#147b87');ax.set_xlim(-.4,n+1.4);ax.set_ylim(-1,1);ax.axis('off');ax.text(0,.15,'Sender',ha='center');ax.text(n+1,.15,'Receiver',ha='center')
                for i,l in enumerate(links,1):ax.text(i,.15,f'R{i}',ha='center');ax.text(i,-.18,f"{l['delay']:g} ms\n{l['loss']:g}% loss\n{l['corrupt']:g}% corrupt",ha='center',fontsize=8)
            else:ax.axis('off');ax.text(.5,.5,'No topology experiment',ha='center',transform=ax.transAxes)
            br=benchmark.get('rows',[])
            for m in sorted(set(r['mode'] for r in br)):
                vals=sorted(set(r['value'] for r in br if r['mode']==m));means=[]
                for v in vals:
                    a=[r['goodput'] for r in br if r['mode']==m and r['value']==v and r['goodput'] is not None];means.append(sum(a)/len(a) if a else float('nan'))
                bx.plot(vals,means,'o-',label=m)
            bx.set(title='Benchmark mean recorded goodput',xlabel=benchmark.get('config',{}).get('axis','Scenario'),ylabel='KiB/s');bx.grid(alpha=.2)
            if bx.lines:bx.legend()
            fig.tight_layout(rect=(.05,.05,.95,.94));pdf.savefig(fig)
    return output.getvalue()
