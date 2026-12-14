"""V7 acceptance center: run the existing official verifier in isolated workspaces."""
from pathlib import Path
import subprocess, sys, tempfile, threading, re, os

IDS = [f'T{i}' for i in range(1,11)] + [f'B{i}' for i in range(1,5)]
ROOT = Path(__file__).resolve().parents[1]

class TestCenter:
    def __init__(self):
        self.lock=threading.RLock()
        self.active=False; self.results={}; self.lines=[]; self.reports={}; self.error=None
    def start(self, case):
        if case not in IDS+['all']: raise ValueError('Unknown acceptance test')
        with self.lock:
            if self.active: raise ValueError('Tests already running')
            selected=IDS[:] if case=='all' else [case]
            if case in ('T7','T8'): selected=['T7','T8']
            if case in ('T9','T10'): selected=['T9','T10']
            self.active=True; self.results={x:'QUEUED' for x in selected}; self.lines=[]; self.reports={}; self.error=None
            threading.Thread(target=self.worker,args=(selected,),daemon=True).start()
    def worker(self, selected):
        # Execute groups independently so a failure doesn't suppress later tests.
        try:
            for case in selected:
                group=['T7','T8'] if case in ('T7','T8') else ['T9','T10'] if case in ('T9','T10') else [case]
                with self.lock:
                    if self.results[case]!='QUEUED': continue
                    for x in group: self.results[x]='RUNNING'
                    self.lines.append('=== '+ ' + '.join(group)+' ===')
                with tempfile.TemporaryDirectory(prefix='minitcp-acceptance-') as tmp:
                    command=[sys.executable,'-u',str(ROOT/'verify.py')]+[v for x in group for v in ('--case',x)]
                    env=dict(os.environ,PYTHONIOENCODING='utf-8',MINITCP_NO_BROWSER='1')
                    with subprocess.Popen(command,cwd=tmp,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8',errors='replace') as proc:
                        for line in proc.stdout:
                            line=line.rstrip()
                            with self.lock:
                                self.lines.append(line)
                                m=re.fullmatch(r'PASS (T\d+|B\d+)',line)
                                if m and m[1] in group: self.results[m[1]]='PASS'
                        code=proc.wait()
                    evidence=Path(tmp)/'verification'
                    report='\n'.join(p.read_text(encoding='utf-8',errors='replace') for p in (evidence/'test_results.txt',evidence/'bonus_results.txt') if p.exists())
                    with self.lock:
                        for x in group:
                            self.reports[x]=report
                            if self.results[x]!='PASS': self.results[x]='FAIL' if code else 'NOT VERIFIED'
        except Exception as exc:
            with self.lock:
                self.error=str(exc)
                for x in self.results:
                    if self.results[x]=='RUNNING': self.results[x]='ERROR'
        finally:
            with self.lock: self.active=False
    def state(self):
        with self.lock: return dict(active=self.active,results=dict(self.results),lines=self.lines[-400:],error=self.error)
    def report(self, case):
        with self.lock:
            if case=='all':
                return {'text':'\n\n'.join(f'=== {x} ===\n{self.reports[x]}' for x in self.reports if x not in ('T8','T10'))}
            return {'text':self.reports.get(case,'')}
