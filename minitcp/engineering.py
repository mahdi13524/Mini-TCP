"""Bounded application-level UDP capture and independent real-transfer benchmark."""
import csv, io, struct, socket, time, threading, tempfile
from pathlib import Path
from .wire import HEADER, checksum, MODES
from .channel import Impairment
from .server import Receiver
from .transfer import Transfer, open_source

class Capture:
    def __init__(self):
        self.lock=threading.RLock(); self.frames=[]; self.faults=[]; self.bytes=0; self.omitted=0
    def record(self, data, source, dest):
        with self.lock:
            if self.bytes+len(data)>8_000_000 or len(self.frames)>=20000:
                self.omitted+=1; return
            self.frames.append((time.time(),source,dest,data)); self.bytes+=len(data)
    def fault(self, before, after, seq, attempt):
        if after is None or before==after:return
        with self.lock:
            if len(self.faults)<1000:self.faults.append((seq,attempt,before,after))
    def list(self, offset=0):
        with self.lock:
            rows=[]
            for i,(t,s,d,b) in enumerate(self.frames[offset:offset+400],offset):
                f=HEADER.unpack_from(b) if len(b)>=HEADER.size else None
                rows.append(dict(i=i,t=t,src=s[1],dst=d[1],length=len(b),flags=f[2] if f else None,valid=valid(b)))
            return dict(rows=rows,count=len(self.frames),omitted=self.omitted,faults=[dict(i=i,seq=f[0],attempt=f[1]) for i,f in enumerate(self.faults)])
    def detail(self,index,fault=False):
        with self.lock:
            arr=self.faults if fault else self.frames
            if not 0<=index<len(arr):raise ValueError('Packet not found')
            row=arr[index]
            if fault:
                seq,attempt,before,after=row
                return dict(seq=seq,attempt=attempt,before=decode(before),after=decode(after),changes=[dict(byte=i,mask=a^b) for i,(a,b) in enumerate(zip(before,after)) if a!=b])
            return decode(row[3])
    def pcap(self):
        # DLT_RAW (101): reconstructed IPv4/UDP envelopes around exactly the bytes
        # passed successfully to sendto. No claim of OS-level packet capture.
        out=io.BytesIO();out.write(struct.pack('<IHHIIII',0xa1b2c3d4,2,4,0,0,65535,101))
        with self.lock:frames=list(self.frames)
        for i,(t,s,d,b) in enumerate(frames):
            src,dst=socket.inet_aton(s[0]),socket.inet_aton(d[0]); udp=struct.pack('!HHHH',s[1],d[1],8+len(b),0)+b
            ip=struct.pack('!BBHHHBBH4s4s',0x45,0,20+len(udp),i%65536,0,64,17,0,src,dst)
            ip=ip[:10]+struct.pack('!H',checksum(ip))+ip[12:];frame=ip+udp
            sec=int(t);out.write(struct.pack('<IIII',sec,int((t-sec)*1e6),len(frame),len(frame)));out.write(frame)
        return out.getvalue()

def valid(b):
    return len(b)>=17 and checksum(b[:15]+b'\0\0'+b[17:])==HEADER.unpack_from(b)[5] and HEADER.unpack_from(b)[4]==len(b)-17

def decode(b):
    if len(b)<17:return dict(hex=b.hex(),valid=False)
    seq,ack,flags,window,length,stored=HEADER.unpack_from(b)
    z=b[:15]+b'\0\0'+b[17:];padded=z+b'\0' if len(z)%2 else z
    words=struct.unpack('!'+str(len(padded)//2)+'H',padded);total=0;steps=[]
    for i,w in enumerate(words):
        total+=w;total=(total&65535)+(total>>16)
        steps.append(dict(word=i,value=w,sum=total))
    return dict(hex=b.hex(),seq=seq,ack=ack,flags=flags,window=window,length=length,stored=stored,computed=checksum(z),valid=valid(b),steps=steps,word_count=len(words),folded_sum=total)

class Benchmark:
    def __init__(self):
        self.lock=threading.RLock();self.active=False;self.rows=[];self.total=0;self.error=None;self.cancelled=False;self.config={}
    def start(self,data):
        axis=data.get('axis','loss'); values=data.get('values',[0,5,10]);modes=data.get('modes',['gbn','sr','stop_and_wait']);reps=int(data.get('reps',1));size=int(data.get('size',16000));delay=float(data.get('delay',10));seed=int(data.get('seed',2026))
        if axis not in ('loss','corrupt','delay') or not isinstance(values,list) or not 1<=len(values)<=5 or not isinstance(modes,list) or not modes or len(set(modes))!=len(modes) or any(m not in MODES for m in modes) or reps not in (1,2,3) or size not in (8000,16000,32000) or not 0<=delay<=100 or not 0<=seed<2**64:raise ValueError('Invalid benchmark configuration')
        values=[float(v) for v in values];limit=100 if axis=='delay' else 30
        if any(not 0<=v<=limit for v in values) or len(set(values))!=len(values):raise ValueError('Invalid sweep values')
        if len(values)*len(modes)*reps>60:raise ValueError('Maximum 60 trials')
        with self.lock:
            if self.active:raise ValueError('Benchmark already active')
            self.rows=[];self.error=None;self.cancelled=False;self.active=True;self.total=len(values)*len(modes)*reps;self.config=dict(axis=axis,values=values,modes=modes,reps=reps,size=size,delay=delay,seed=str(seed))
            threading.Thread(target=self.worker,args=(axis,values,modes,reps,size,delay,seed),daemon=True).start()
    def worker(self,axis,values,modes,reps,size,delay,seed):
        try:
            with tempfile.TemporaryDirectory(prefix='minitcp-benchmark-') as tmp:
                root=Path(tmp);src=root/'benchmark.bin';src.write_bytes((Path(__file__).resolve().parents[1]/'sample.bin').read_bytes()[:size]); dest=root/'received';dest.mkdir()
                for v in values:
                    sim=Impairment.parse(v/100 if axis=='loss' else 0,v/100 if axis=='corrupt' else 0,v if axis=='delay' else delay,0)
                    for rep in range(reps):
                        for mode in modes:
                            if self.cancelled:return
                            stop=threading.Event();rx=Receiver(('127.0.0.1',0),dest,log=lambda _:None);th=threading.Thread(target=rx.run,args=(stop,),daemon=True);th.start()
                            try:
                                with open_source(src) as source:
                                    t=Transfer(source,mode,sim,rx.sock.getsockname(),(seed+rep)%2**64,log=lambda _:None,cancel=lambda:self.cancelled);r=t.run();rates=r.rates()
                                row=dict(value=v,rep=rep+1,mode=mode,seed=str((seed+rep)%2**64),status=r.status,integrity=r.integrity,seconds=r.seconds,goodput=rates[1] if rates else None,throughput=rates[0] if rates else None,retx=r.retransmissions,timeouts=r.timeouts,received=r.received)
                                with self.lock:self.rows.append(row)
                            finally:stop.set();th.join();rx.close()
        except Exception as e:
            with self.lock:self.error=str(e)
        finally:
            with self.lock:self.active=False
    def state(self):
        with self.lock:return dict(active=self.active,rows=list(self.rows),total=self.total,error=self.error,cancelled=self.cancelled,config=dict(self.config))
    def csv(self):
        state=self.state();out=io.StringIO();cols=['axis','value','rep','mode','seed','size','base_delay','status','integrity','seconds','goodput','throughput','retx','timeouts','received'];w=csv.DictWriter(out,fieldnames=cols);w.writeheader()
        for r in state['rows']:w.writerow(dict(r,axis=state['config']['axis'],size=state['config']['size'],base_delay=state['config']['delay']))
        return out.getvalue()
