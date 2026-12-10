import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys
import unittest
from quality_gate import check

class GateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=TemporaryDirectory()
        cls.base=Path(cls.tmp.name)
        subprocess.run([sys.executable,'replay.py','--demo','--out',str(cls.base)],
                       check=True,stdout=subprocess.DEVNULL)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_demo_and_counts(self):
        r=check(self.base)
        self.assertTrue(r['ready'])
        self.assertEqual(r['data'],'synthetic_demo')
        self.assertEqual(r['periods']['all']['missing'],48)
        self.assertEqual(r['periods']['all']['no_fill'],92)

    def test_strict_missing_limit(self):
        r=check(self.base,max_missing=.05)
        self.assertFalse(r['ready'])
        self.assertIn('all: missing above limit or empty',r['issues'])

    def test_reject_missing_with_label(self):
        with TemporaryDirectory() as temp:
            p=Path(temp)
            for f in ('summary.json','audit.csv','learning.csv'):
                (p/f).write_bytes((self.base/f).read_bytes())
            with (p/'audit.csv').open(newline='',encoding='utf8') as f:
                rows=list(csv.DictReader(f))
            row=next(x for x in rows if x['status']=='missing')
            row['net_pnl']='0'
            with (p/'audit.csv').open('w',newline='',encoding='utf8') as f:
                w=csv.DictWriter(f,fieldnames=tuple(rows[0]))
                w.writeheader()
                w.writerows(rows)
            with self.assertRaisesRegex(ValueError,'Missing opportunity has a label'):
                check(p)

if __name__=='__main__':
    unittest.main()
