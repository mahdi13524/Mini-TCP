"""V8 integration tests: real API, UDP payloads, byte-level checks and benchmark."""
import base64,csv,hashlib,io,json,re,struct,subprocess,sys,tempfile,time,urllib.request,urllib.error
from pathlib import Path
ROOT=Path(__file__).resolve().parent

def main():
    p=subprocess.Popen([sys.executable,'-u',str(ROOT/'lab.py'),'--no-browser'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    try:
        url=re.search(r'http://127\.0\.0\.1:\d+/',p.stdout.readline())[0]
        html=urllib.request.urlopen(url+'engineering',timeout=5).read().decode();token=re.search(r"token='([^']+)'",html)[1]
        def api(path,body=None):
            req=urllib.request.Request(url+path,json.dumps(body or {}).encode(),{'Content-Type':'application/json','X-Lab-Token':token})
            return json.load(urllib.request.urlopen(req,timeout=12))
        def wait(path):
            end=time.monotonic()+70
            while time.monotonic()<end:
                s=api(path)
                if not s['active']:return s
                time.sleep(.08)
            raise AssertionError('timeout waiting for '+path)
        content=(ROOT/'sample.bin').read_bytes()[:32017]
        assert api('file/select',{'name':'custom-test.bin','base64':base64.b64encode(content).decode()})['size']==len(content)
        api('start',dict(kind='studio',mode='sr',loss=0,corrupt=.1,reorder=0,delay=15,seed='2026'))
        s=wait('engineering/state');r=s['runs'][0];assert r['result']['integrity']=='MATCH' and r['tx']['next_seq']==34 and not r['tx']['pending'] and r['rx']['next_seq']==34
        print('PASS E1: real send/receive window state, final partial segment and pending ACKs',flush=True)
        saved=api('engineering/state',{'action':'received'});assert base64.b64decode(saved['base64'])==content and r['file_evidence']['received_sha256']==hashlib.sha256(content).hexdigest()
        print('PASS E2: custom file upload, transfer, download and SHA-256',flush=True)
        cap=api('engineering/state',{'action':'capture'});assert cap['count']>0 and cap['faults'];detail=api('engineering/state',{'action':'packet','index':cap['faults'][0]['i'],'fault':True});assert detail['before']['valid'] and not detail['after']['valid'] and len(detail['changes'])==1 and detail['changes'][0]['mask'].bit_count()==1
        print('PASS E3: captured before/after corruption differs by one bit; checksum invalid',flush=True)
        raw=base64.b64decode(api('engineering/state',{'action':'pcap'})['base64']);assert struct.unpack_from('<IHHIIII',raw)==(0xa1b2c3d4,2,4,0,0,65535,101)
        i=24;frames=[]
        from minitcp.wire import checksum
        while i<len(raw):
            _,_,n,o=struct.unpack_from('<IIII',raw,i);i+=16;f=raw[i:i+n];i+=n;assert n==o and f[0]==0x45 and f[9]==17 and checksum(f[:20])==0 and struct.unpack_from('!H',f,2)[0]==n and struct.unpack_from('!H',f,24)[0]==n-20;frames.append(f[28:])
        assert i==len(raw) and len(frames)==cap['count'] and detail['after']['hex'] in [f.hex() for f in frames]
        print('PASS E4: PCAP contains exact emitted corrupted datagram and valid IPv4/UDP lengths',flush=True)
        api('start',dict(kind='battle',mode='gbn',loss=0,corrupt=0,reorder=0,delay=1,seed='2026'));s=wait('engineering/state');assert len(s['runs'])==4 and all(r['result']['integrity']=='MATCH' and r['result']['goodput']>0 for r in s['runs'])
        print('PASS E5: comparable real lane metrics for analysis',flush=True)
        api('benchmark/start',dict(axis='loss',values=[0,5],modes=['gbn','sr'],size=8000,reps=2,delay=1,seed='2026'))
        b=wait('benchmark/state');assert not b['error'] and len(b['rows'])==8 and all(x['integrity']=='MATCH' for x in b['rows']);rows=list(csv.DictReader(io.StringIO(api('benchmark/csv')['text'])));assert len(rows)==8 and rows[0]['axis']=='loss'
        print('PASS E6: 8 real benchmark trials, matching files and CSV export',flush=True)
        api('file/select',{'reset':True});s=api('engineering/state');assert s['file']=='sample.bin' and s['size']==512000 and not s['runs']
        print('PASS E7: restored bundled source, old session cleared',flush=True)
    finally:p.terminate();p.wait(timeout=10)
if __name__=='__main__':main()
