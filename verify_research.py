"""Quick smoke tests for the repaired V10.1 research platform."""
from pathlib import Path
import time
from minitcp.research import Research

ROOT = Path(__file__).resolve().parent


def wait(r: Research, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        st = r.state()
        if not st['active']:
            return st
        time.sleep(0.1)
    raise TimeoutError('research test timed out')


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def main():
    r = Research(str(ROOT / 'sample.bin'))

    r.start({'kind':'designer','mode':'gbn','initial_cwnd':2,'ssthresh':18,'dup_thresh':4,'timer_floor_ms':65,'loss':0,'delay':0})
    st = wait(r)
    row = st['rows'][0]
    check(row['status'] == 'OK' and row['integrity'] == 'MATCH', 'designer run failed')
    check(row['dup_thresh'] == 4, 'designer dup-threshold not applied')

    r.start({'kind':'multi','mode':'gbn','clients':3,'loss':2,'delay':10,'bottleneck_kib_s':300})
    st = wait(r)
    summary = st['rows'][-1]
    check(summary['summary'] == 'parallel_clients', 'multi summary missing')
    check(summary['clients'] == 3 and summary['pass_count'] == 3, 'multi-client run incomplete')
    check(summary['bottleneck_kib_s'] == 300.0, 'shared bottleneck metadata missing')

    r.start({'kind':'stress','mode':'gbn','iterations':3,'loss':0,'delay':0})
    st = wait(r)
    summary = st['rows'][-1]
    check(summary['summary'] == 'stress' and summary['iterations'] == 3, 'stress summary mismatch')

    print('PASS V10.1 Research: designer, multi-client shared bottleneck, stress test')


if __name__ == '__main__':
    main()
