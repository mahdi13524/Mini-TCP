"""Independent V12 tests with actual UDP and a temporary recorder."""
import tempfile
from unittest.mock import patch
from pathlib import Path
from minitcp.world import World
ROOT=Path(__file__).resolve().parent

def main():
    with tempfile.TemporaryDirectory() as tmp:
        archive=Path(tmp)/'flight.json'; w=World(ROOT/'sample.bin',archive)
        def run(kind,**opts):
            w.start(dict(kind=kind,**opts));w.thread.join(90);s=w.state();assert not s['active'] and not s['error'],s['error'];assert s['rows'] and all(r['verified'] and r['status']=='OK' for r in s['rows']),s['rows'];return s
        s=run('failover');r=s['rows'][0];assert r['switches']==1 and r['path_a'] and r['path_b'] and r['dropped'] and r['retx'];print('PASS failover: both UDP routes and intact file',flush=True)
        s=run('multipath');r=s['rows'][0];assert r['path_a']>5 and r['path_b']>5;print('PASS multipath: both UDP routes',flush=True)
        s=run('adaptive',loss=2,delay=2);assert len(s['rows'])==4 and s['rows'][-1]['label'].startswith('Selected');print('PASS adaptive: three probes and selected transfer',flush=True)
        s=run('traffic',traffic=110);assert s['rows'][0]['background_received']>0;print('PASS traffic: actual background UDP delivery',flush=True)
        s=run('qos',traffic=110);assert len(s['rows'])==2 and all(r['background_received']>0 for r in s['rows']);print('PASS QoS: two queue disciplines',flush=True)
        for i,fault in enumerate(('loss','corrupt','reorder')):
            with patch('minitcp.world.random.choice',return_value=fault):
                s=run('detective',difficulty='advanced' if fault=='reorder' else 'basic')
            assert s['question'] and any(e['kind']=='PROTOCOL' and '['+fault.upper()+']' in e.get('message','') for e in s['events']),fault
            assert w.submit({'answer':fault})['correct'] and w.score==i+1
        print('PASS detective: all three real fault types and grading',flush=True)
        s=run('world');assert any(e['kind']=='DATA' for e in s['events']) and any(e['kind']=='ACK' for e in s['events']);print('PASS world: actual DATA and ACK events',flush=True)
        restored=World(ROOT/'sample.bin',archive);assert len(restored.records)==9 and restored.records[0]['events'];print('PASS flight recorder: persisted and restored traces',flush=True)
if __name__=='__main__':main()
