"""Exercise all three Ultimate experiments through the local HTTP API and real UDP.
Run: python verify_ultimate.py (no browser dependency). Existing receiver not used.
"""
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parent


def require(condition, msg):
    if not condition:
        raise AssertionError(msg)


def main():
    with tempfile.TemporaryDirectory(prefix='ultimate-verify-') as tmp:
        source = Path(tmp)/'test.bin'
        source.write_bytes((ROOT/'sample.bin').read_bytes()[:64000])
        proc = subprocess.Popen([sys.executable,'-u',str(ROOT/'lab.py'),'--file',str(source),'--no-browser'],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            line = proc.stdout.readline()
            url = re.search(r'http://127\.0\.0\.1:\d+/',line).group()
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            page = opener.open(url+"classic",timeout=5).read().decode()
            token = re.search(r"token='([^']+)'",page).group(1)
            for marker in ('senderlog','receiverlog','Packet Inspector','SENDER CONSOLE','RECEIVER CONSOLE','exportSession'):
                require(marker in page, f'missing dual-console UI element: {marker}')
            def api(path, data, expected=200):
                request=urllib.request.Request(url+path,json.dumps(data).encode(),
                    {'Content-Type':'application/json','X-Lab-Token':token})
                try:
                    response=opener.open(request,timeout=5)
                except urllib.error.HTTPError as err:
                    response=err
                with response:
                    require(response.code==expected,f'{path}: expected {expected}, got {response.code}')
                    return json.load(response)
            def wait(job, timeout=45):
                end=time.monotonic()+timeout; capture={}; saw_active=False
                while time.monotonic()<end:
                    s=api('state',{m:len(es) for m,es in capture.items()})
                    require(s['id']==job,'wrong experiment ID')
                    saw_active |= s['active']
                    for r in s['runs']:
                        capture.setdefault(r['mode'],[]).extend(r['events'])
                    if not s['active'] and all(len(capture[r['mode']])==r['count'] for r in s['runs']):
                        return s,capture,saw_active
                    time.sleep(.04)
                raise AssertionError('experiment did not finish in time')
            def start(kind,mode='gbn',loss=.05,corrupt=0,delay=15,reorder=0):
                return api('start',dict(kind=kind,mode=mode,seed='2026',loss=loss,corrupt=corrupt,delay=delay,reorder=reorder))['id']
            job=start('battle');s,cap,active=wait(job)
            require(active,'battle never reported live state')
            require(len(s['runs'])==4,'expected four lanes')
            for r in s['runs']:
                res=r['result'];require(res and res['status']=='OK',str(r))
                require(res['integrity']==('MISMATCH' if r['mode']=='raw' else 'MATCH'),str(res))
                print(f"BATTLE {r['mode']}: {res['integrity']}, {res['attempts']} attempts, {res['goodput']:.2f} KiB/s",flush=True)
            print('PASS U1: four real UDP transfers; matching seed; reliable modes MATCH',flush=True)
            job=start('journey');s,cap,_=wait(job);es=cap['gbn'];res=s['runs'][0]['result']
            require(res['integrity']=='MATCH','journey integrity')
            require(sum(e['kind']=='DROP' for e in es)==2,'expected two planned drops')
            require(any(e.get('attempt',0) and e['attempt']>1 for e in es),'no retransmissions')
            require(any(e['kind']=='RX' and e.get('packet')=='ACK' for e in es),'no actual ACKs')
            require(any(e['kind']=='RECEIVER_RX' and e.get('packet')=='DATA' for e in es),'no actual receiver data arrivals')
            print(f"PASS U2: {len(es)} actual observations, two drops, ACKs, receiver arrivals, MATCH",flush=True)
            jr=s['runs'][0]
            sk={e['kind'] for e in jr['sender_log']}; rk={e['kind'] for e in jr['receiver_log']}
            require(jr['endpoints']['sender'] and jr['endpoints']['receiver'],'missing live UDP endpoints')
            require(jr['endpoints']['sender'] != jr['endpoints']['receiver'],'sender and receiver endpoints must be distinct')
            require({'DATA_TX','RX'} <= sk,'sender console missing DATA/ACK observations')
            require({'RECEIVER_RX','RECEIVER_TX','RECEIVER'} <= rk,'receiver console missing RX/TX/application observations')
            print('PASS U6: independent live Sender/Receiver consoles, distinct UDP endpoints, DATA/ACK and receiver save logs',flush=True)
            data_tx=next(e for e in jr['sender_log'] if e['kind']=='DATA_TX')
            require(data_tx['header_size']==17 and data_tx['flags_hex']=='0x08','incorrect packet header/flags telemetry')
            require(data_tx['checksum_status']=='valid' and data_tx['checksum'].startswith('0x'),'missing checksum telemetry')
            require(data_tx['size']==1000 and data_tx['payload_preview'],'missing payload inspection data')
            require(data_tx['raw_seq'] is not None and data_tx['raw_ack'] is not None,'missing raw 32-bit sequence fields')
            print('PASS U7: Packet Inspector exposes raw 32-bit fields, 17-byte header, checksum, window and payload preview',flush=True)
            job=start('chaos','stop_and_wait',0,0,30,0)
            time.sleep(.3)
            api('change',dict(loss=.1,corrupt=.1,delay=30,reorder=.1))
            api('change',dict(loss=.1,corrupt=.1,delay=35,reorder=.1),400)
            s,cap,_=wait(job);es=cap['stop_and_wait'];res=s['runs'][0]['result']
            require(res['integrity']=='MATCH','chaos integrity')
            require(any('[CHAOS]' in (e.get('message') or '') for e in es),'missing live change log')
            require(any(e['kind']=='DROP' for e in es),'no live drop')
            require(any(e['kind']=='RECEIVER_REJECT' for e in es),'no actual checksum reject')
            print(f"PASS U3: probabilities changed live; {res['retx']} retransmissions; MATCH; delay change rejected",flush=True)
            job=start('chaos','stop_and_wait',0,0,100,0)
            api('cancel',{});s,cap,_=wait(job,10)
            require(s['runs'][0]['result']['status']=='CONNECTION_ERROR','cancel did not terminate')
            print('PASS U4: stop cancels transfer and releases receiver',flush=True)
            api('start',dict(kind='battle',loss=2),400)
            print('PASS U5: invalid parameters rejected',flush=True)
            print('PASS 7/7 Ultimate checks',flush=True)
        finally:
            proc.terminate();proc.wait(timeout=10)

if __name__=='__main__':
    main()
