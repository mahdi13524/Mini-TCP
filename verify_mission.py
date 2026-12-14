"""V11 independent integration tests through the real local HTTP and UDP APIs."""
import json, os, re, subprocess, sys, tempfile, time, urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parent

def main():
    with tempfile.TemporaryDirectory(prefix='v11-check-') as tmp:
        env=dict(os.environ,MINITCP_NO_BROWSER='1',PYTHONDONTWRITEBYTECODE='1',PYTHONIOENCODING='utf-8',MINITCP_MISSION_ARCHIVE=str(Path(tmp)/'history.json'),MINITCP_WORLD_ARCHIVE=str(Path(tmp)/'flight.json'))
        proc=subprocess.Popen([sys.executable,'-u',str(ROOT/'lab.py'),'--no-browser'],cwd=tmp,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
        try:
            line=proc.stdout.readline();url=re.search(r'http://127\.0\.0\.1:\d+/',line).group();page=urllib.request.urlopen(url+'mission').read().decode();token=re.search(r"const token='([^']+)'",page).group(1)
            def api(path,body={}):
                req=urllib.request.Request(url+path,data=json.dumps(body).encode(),headers={'Content-Type':'application/json','X-Lab-Token':token});return json.loads(urllib.request.urlopen(req,timeout=10).read())
            def wait(kind,opts={},timeout=180):
                api('mission/start',dict(kind=kind,**opts));end=time.monotonic()+timeout
                while time.monotonic()<end:
                    s=api('mission/state')
                    if not s['active']:
                        assert not s['error'],s['error'];return s
                    time.sleep(.15)
                raise TimeoutError(kind)
            assert api('mission/overview')['lab']['lanes']==[];print('PASS M11-01: idle overview reports actual empty lab',flush=True)
            s=wait('demo',{'delay':2});assert len(s['rows'])==4 and s['rows'][0]['integrity']=='MISMATCH' and not s['rows'][0]['verified'] and all(r['verified'] and r['integrity']=='MATCH' for r in s['rows'][1:]);print('PASS M11-02: four actual demo stages, raw hole and intact reliable transfers',flush=True)
            assert any(c['seq']==12 and c['follow'] for c in s['forensics']);print('PASS M11-03: same-segment fault/retransmission correlation',flush=True)
            assert any(e['kind']=='CONTROL_TX' for e in s['events']) and any(e['kind']=='RX' for e in s['events']);print('PASS M11-04: sequence diagram source is actual observed send/reply traffic',flush=True)
            for lesson in ('handshake','checksum','rto','gbn','sr','reno','flow'):
                s=wait('academy',{'lesson':lesson,'delay':2});assert len(s['rows'])==1 and s['rows'][0]['verified'],lesson
            print('PASS M11-05: seven academy scenarios independently verified',flush=True)
            s=wait('optimize',{'mode':'gbn','loss':2,'delay':2});assert len(s['rows'])==8 and all(r['verified'] for r in s['rows']) and len({r['label'] for r in s['rows']})==4 and {r['seed'] for r in s['rows']}=={2026,2027};print('PASS M11-06: eight real optimization trials, paired seeds and byte checks',flush=True)
            s=wait('tournament',{'delay':2});assert len(s['rows'])==12 and all(r['verified'] for r in s['rows'] if r['mode']!='raw');print('PASS M11-07: twelve actual tournament trials',flush=True)
            s=wait('heatmap',{'mode':'sr'});assert len(s['rows'])==9 and all(r['verified'] for r in s['rows']) and len({(r['loss'],r['delay']) for r in s['rows']})==9;print('PASS M11-08: all nine heatmap cells measured',flush=True)
            api('start',dict(kind='chaos',mode='gbn',loss=0,corrupt=0,reorder=0,delay=0,seed=2026));end=time.monotonic()+20
            while time.monotonic()<end:
                o=api('mission/overview')
                if not o['lab']['active'] and o['lab']['lanes'][0]['result']:break
                time.sleep(.1)
            assert o['lab']['lanes'][0]['result']['integrity']=='MATCH';time.sleep(.8);h=api('mission/history')['history'];assert any(x['source']=='lab' for x in h) and len(h)>=12 and json.loads((Path(tmp)/'history.json').read_text(encoding='utf-8'))==h;print('PASS M11-09: persistent archive includes old lab and V11 experiments',flush=True)
            if '--regression' in sys.argv:
                s=wait('regression',timeout=650);assert len(s['suites'])==9 and all(x['status']=='PASS' for x in s['suites']),[(x['name'],x['status'],x['output'][-800:]) for x in s['suites']];assert sum(x['passed'] for x in s['suites'])==77;print('PASS M11-10: Regression Center ran all nine suites, 77 checks',flush=True)
                evidence=ROOT/'V12_evidence';evidence.mkdir(exist_ok=True)
                for x in s['suites']:(evidence/('regression_'+x['name']+'.txt')).write_text(x['output'],encoding='utf-8')
        finally:proc.terminate();proc.wait(timeout=10)
if __name__=='__main__':main()
