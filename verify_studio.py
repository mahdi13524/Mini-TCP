"""V7 integration tests using the real local HTTP API and UDP sockets."""
import json, pathlib, re, subprocess, sys, tempfile, time, urllib.request
ROOT=pathlib.Path(__file__).resolve().parent

def main():
    with tempfile.TemporaryDirectory() as tmp:
        src=pathlib.Path(tmp)/'demo.bin';src.write_bytes((ROOT/'sample.bin').read_bytes()[:64000])
        proc=subprocess.Popen([sys.executable,'-u',str(ROOT/'lab.py'),'--file',str(src),'--no-browser'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
        try:
            url=re.search(r'http://127\.0\.0\.1:\d+/',proc.stdout.readline())[0]
            page=urllib.request.urlopen(url+'studio',timeout=5).read().decode();token=re.search(r"token='([^']+)'",page)[1]
            def api(path,data=None):
                req=urllib.request.Request(url+path,json.dumps(data or {}).encode(),{'Content-Type':'application/json','X-Lab-Token':token})
                return json.load(urllib.request.urlopen(req,timeout=10))
            def start(mode,delay,loss=0):
                api('start',dict(kind='studio',mode=mode,seed='2026',loss=loss,corrupt=0,reorder=0,delay=delay))
            def wait(mode,deadline=30):
                events=[];end=time.monotonic()+deadline
                while time.monotonic()<end:
                    state=api('state',{mode:len(events)});r=state['runs'][0];events.extend(r['events'])
                    if not state['active'] and len(events)==r['count']:return r,events
                    time.sleep(.04)
                raise AssertionError('session did not finish')
            start('gbn',60);time.sleep(.35);api('inject',dict(action='loss',seq=19));api('inject',dict(action='corrupt',seq=25));r,e=wait('gbn')
            assert r['result']['integrity']=='MATCH' and r['file_evidence']['source_sha256']==r['file_evidence']['received_sha256']
            assert any(x['kind']=='DROP' and x['seq']==19 for x in e)
            assert any(x['kind']=='CORRUPTED_TX' and x['seq']==25 for x in e)
            assert any(x['kind']=='TX_STATE' and 'timers' in x['state'] for x in e)
            assert sum(x['state']['accepted'] for x in e if x['kind']=='RX_STATE')==64
            print('PASS S1: targeted live loss/corruption, real recovery, snapshots, independently matching hashes',flush=True)
            start('raw',0,.1);r,e=wait('raw');accepted=sum(x['state']['accepted'] for x in e if x['kind']=='RX_STATE');assert r['result']['integrity']=='MISMATCH' and r['file_evidence']['saved_bytes']==accepted*1000 and accepted<64
            print('PASS S2: raw file reconstruction matches actual saved byte count',flush=True)
            start('gbn',60);time.sleep(.45);api('inject',dict(action='receiver_pause',duration=.4));r,e=wait('gbn');assert r['result']['integrity']=='MATCH';assert any(x['kind']=='RECEIVER' and 'Receiver paused:' in x.get('message','') for x in e)
            print('PASS S3: temporary receiver input outage, actual receiver discards and recovery',flush=True)
            api('tests/start',{'case':'T1'});end=time.monotonic()+30
            while time.monotonic()<end:
                t=api('tests/state')
                if not t['active']:break
                time.sleep(.1)
            assert t['results'].get('T1')=='PASS' and 'Sender console' in api('tests/report',{'case':'T1'})['text']
            print('PASS S4: official T1 executes in Test Center; real transcript available',flush=True)
        finally:proc.terminate();proc.wait(timeout=10)
if __name__=='__main__':main()
