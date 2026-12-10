import unittest
from rule_lab import demo, parts, run

class TestRuleLab(unittest.TestCase):
    def test_demo_reproducible(self):
        r=run(list(demo()),('x_a','x_b','x_c'))
        self.assertEqual(r['test_rows'],120)
        self.assertTrue(r['candidate_rules'])
    def test_no_candidate(self):
        rows=[(t,k,x,-1) for t,k,x,_ in demo()]
        self.assertEqual(run(rows,('x_a','x_b','x_c'))['result'],'no_candidate_on_validation')
    def test_labels_are_purged(self):
        rows=[(t,k+100,x,y) for t,k,x,y in demo()]
        a,b,c,p=parts(rows)
        self.assertGreater(p,0)
        self.assertLess(max(r[1] for r in a),min(r[0] for r in b))
        self.assertLess(max(r[1] for r in b),min(r[0] for r in c))
    def test_holdout_cannot_select_candidate(self):
        a=list(demo())
        b=[(t,k,x,y if i<480 else -2.) for i,(t,k,x,y) in enumerate(a)]
        r,s=(run(z,('x_a','x_b','x_c')) for z in (a,b))
        self.assertEqual(r['candidate_rules'],s['candidate_rules'])
        self.assertEqual(s['result'],'failed_holdout')
