import unittest
from argparse import Namespace
from replay import simulate

class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.a=Namespace(delay_ms=1000,max_wait_ms=500,max_quote_age_ms=500,
                           lookback_ms=5000,cap_bps=100,adverse_bps=0,shares=1)
        self.plan=('test',100,120,130,1,.05)
        self.q={95000:(.36,.40,10),99999:(.38,.42,10),100500:(.2,.3,99),
                101250:(.39,.42,10)}
    def r(self,plan=None):
        return simulate(plan or self.plan,(sorted(self.q),self.q),self.a)
    def test_asof_and_fee(self):
        a,row=self.r()
        self.assertEqual(a['decision_quote_ms'],99999)
        self.assertEqual(a['execution_quote_ms'],101250)
        self.assertEqual(row[1],130)
        self.assertAlmostEqual(row[2],1-.42-.05*.42*.58)
        self.assertAlmostEqual(row[5],.02)
    def test_cap_no_fill(self):
        self.q[101250]=(.44,.45,10)
        a,row=self.r()
        self.assertEqual(a['status'],'no_fill')
        self.assertEqual(row[1:3],(102,0.))
    def test_missing_has_no_label(self):
        del self.q[101250]
        a,row=self.r()
        self.assertEqual(a['status'],'missing')
        self.assertIsNone(row)
    def test_depth_no_fill(self):
        self.q[101250]=(.39,.42,.1)
        a,row=self.r()
        self.assertEqual(a['reason'],'insufficient_top_level_size')
        self.assertEqual(row[2],0)
    def test_missing_result(self):
        a,row=self.r(('test',100,120,None,None,.05))
        self.assertEqual(a['reason'],'settlement_missing')
        self.assertIsNone(row)
    def test_closed_before_delayed_quote(self):
        a,row=self.r(('test',100,101,130,1,.05))
        self.assertEqual(a['reason'],'arrives_after_close')
        self.assertEqual(row[2],0)
