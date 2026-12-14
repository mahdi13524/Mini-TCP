"""V9 evidence checks on real isolated loopback sockets."""
import base64, unittest
from minitcp.advanced import Advanced, report_pdf
class AdvancedTests(unittest.TestCase):
    def run_case(self, data):
        a=Advanced();a.start(data);a.thread.join(timeout=60)
        self.assertFalse(a.active,'experiment did not finish');s=a.state();self.assertIsNone(s['error']);self.assertFalse(s['relay_errors']);return s
    def test_defense(self):
        s=self.run_case({'kind':'defense'});self.assertEqual(len(s['rows']),4)
        for r in s['rows']:
            self.assertEqual(r['verdict'],'PASS',str({k:v for k,v in r.items() if k not in ('points','accepted')}));self.assertEqual(r['injected'],1);self.assertEqual(r['sha256'],r['source_sha256'])
    def test_topology(self):
        s=self.run_case({'kind':'topology','mode':'sr','links':[{'delay':4,'loss':5},{'delay':6,'corrupt':5}]});r=s['rows'][0];self.assertEqual(r['integrity'],'MATCH');self.assertEqual(len(s['links']),2);self.assertTrue(all(x['forward'] and x['reverse'] for x in s['links']));self.assertNotEqual(s['links'][0]['port'],s['links'][1]['port']);self.assertTrue(s['events']);self.assertEqual(r['sha256'],r['source_sha256'])
    def test_visual(self):
        rgb=bytes(range(256))*48;s=self.run_case({'kind':'visual','width':64,'height':64,'rgb':base64.b64encode(rgb).decode(),'loss':15,'delay':1});self.assertEqual(len(s['rows']),4)
        for r in s['rows']:
            raster=base64.b64decode(r['rgb']);mask=base64.b64decode(r['mask']);self.assertEqual(len(raster),len(rgb));self.assertEqual(sum(mask),r['received']);self.assertTrue(all(a==b for a,b,m in zip(raster,rgb,mask) if m))
            if r['mode']!='raw':self.assertEqual(r['integrity'],'MATCH');self.assertEqual(raster,rgb)
        self.assertEqual(s['rows'][0]['integrity'],'MISMATCH')
    def test_showdown(self):
        s=self.run_case({'kind':'showdown'});self.assertEqual([r['mode'] for r in s['rows']],['os_tcp','gbn','sr']);self.assertTrue(all(r['integrity']=='MATCH' and r['wall']>0 and r['received']==512000 for r in s['rows']));self.assertEqual(len(set(r['sha256'] for r in s['rows'])),1)
    def test_pdf(self):
        s=self.run_case({'kind':'topology','links':[{'delay':1}]});pdf=report_pdf({'runs':[]},{'results':{'T1':'PASS','B2':'FAIL'}},{'rows':[]},s);self.assertTrue(pdf.startswith(b'%PDF'));self.assertGreater(len(pdf),5000)
    def test_invalid(self):
        for data in ({'kind':'topology','links':[{'loss':21}]},{'kind':'visual','width':129},{'kind':'wrong'}):
            with self.assertRaises(ValueError):Advanced().start(data)
if __name__=='__main__':unittest.main(verbosity=2)
