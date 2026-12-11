"""Read-only recorder. Only public GET /book; no credentials, orders, or wallet.

Write quotes.csv compatible with replay.py plus capture.csv and summary.json.
Use a new local output folder per run. No scans, scheduling, or automatic uploads.
"""
import argparse
from collections import Counter
import csv
import json
import math
from pathlib import Path
import re
import statistics
import sys
import time
import unittest
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

API = 'https://clob.polymarket.com/book'
QUOTE = ('market_id','received_ms','bid','ask','ask_size')
AUDIT = ('slot','status','sent_ms','received_ms','venue_ms','rtt_ms','venue_age_ms',
         'cache_age_s','cache_status','bid','ask','ask_size','http_status')

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None

def wall_ms():
    return time.time_ns()//1000000

def top(body,condition,token,received,max_age):
    if not isinstance(body,dict):
        return 'bad_payload',{}
    if body.get('asset_id')!=token or str(body.get('market','')).lower()!=condition:
        return 'identity_mismatch',{}
    try:
        raw=body['timestamp']
        if isinstance(raw,bool) or not re.fullmatch(r'[0-9]{13}',str(raw)):
            raise ValueError()
        venue=int(raw); age=received-venue
        out={'venue_ms':venue,'venue_age_ms':age}
    except (KeyError,ValueError,TypeError,OverflowError):
        return 'bad_venue_time',{}
    if age<0:return 'clock_inverted',out
    if age>max_age:return 'stale_venue',out
    def levels(rows):
        out=[]
        for q in rows:
            p,s=float(q['price']),float(q['size'])
            if not (math.isfinite(p) and math.isfinite(s) and 0<=p<=1 and s>=0):
                raise ValueError()
            if s>0:out.append((p,s))
        return out
    try:
        bids,asks=levels(body['bids']),levels(body['asks'])
        if not bids or not asks:return 'empty_side',out
        bid=max(b[0] for b in bids);ask=min(a[0] for a in asks)
        qty=sum(s for p,s in asks if p==ask)
        if not (0<=bid<=ask<=1 and ask>0 and math.isfinite(qty)):
            return 'bad_book',out
        return 'ok',dict(out,bid=bid,ask=ask,ask_size=qty)
    except (KeyError,TypeError,ValueError,OverflowError):
        return 'bad_book',out

def cache_check(age, status):
    # A proxy can serve a cached book with Age: 0; a reported HIT is still
    # distinguishable from a fresh response and deliberately not exported.
    if age:
        try:
            if int(age.strip())!=0:return False
        except ValueError:return False
    return re.search(r'\b(?:HIT|STALE|UPDATING|REVALIDATED)\b',status or '',re.I) is None

def poll(opener,args,slot):
    req=Request(API+'?'+urlencode({'token_id':args.token}),
                headers={'Accept':'application/json','Cache-Control':'no-cache',
                         'User-Agent':'ai-rule-lab public research snapshot recorder/1.0'},method='GET')
    start=time.monotonic_ns()
    sent=wall_ms()
    rec={'slot':slot,'sent_ms':sent}
    try:
        with opener.open(req,timeout=args.timeout) as resp:
            raw=resp.read(1048577)
            received=wall_ms()
            rec.update(received_ms=received,rtt_ms=(time.monotonic_ns()-start)/1e6,
                       http_status=resp.status,cache_age_s=resp.headers.get('Age',''),
                       cache_status=resp.headers.get('CF-Cache-Status','')[:30])
        if not cache_check(rec['cache_age_s'],rec['cache_status']):
            return dict(rec,status='cached_response')
        if len(raw)>1048576:
            return dict(rec,status='oversize_response')
        status,fields=top(json.loads(raw),args.market_id,args.token,received,args.max_venue_age_ms)
        if received<sent:status='clock_inverted'
        if args.close_s is not None and received>=args.close_s*1000:status='after_close'
        return dict(rec,status=status,**fields)
    except HTTPError as e:
        return dict(rec,status='http_error',http_status=e.code,received_ms=wall_ms())
    except (TimeoutError,URLError,OSError):
        return dict(rec,status='network_error',received_ms=wall_ms())
    except (ValueError,TypeError):
        return dict(rec,status='bad_payload',received_ms=wall_ms())

def collect(args):
    args.out.mkdir(parents=True,exist_ok=False)
    opener=build_opener(NoRedirect())
    slots=math.ceil(args.duration/args.interval)
    begin=time.monotonic()
    end=begin+args.duration
    counts=Counter()
    good=[]
    with (args.out/'capture.csv').open('x',newline='',encoding='utf-8') as f, (
            args.out/'quotes.csv').open('x',newline='',encoding='utf-8') as q:
        audit=csv.DictWriter(f,fieldnames=AUDIT)
        quote=csv.writer(q)
        audit.writeheader();quote.writerow(QUOTE)
        for slot in range(slots):
            planned=begin+slot*args.interval
            if time.monotonic()<planned:
                time.sleep(max(0,planned-time.monotonic()))
            if args.close_s is not None and wall_ms()>=args.close_s*1000:
                rec={'slot':slot,'status':'after_close'}
            elif time.monotonic()>=min(end,planned+args.interval):
                rec={'slot':slot,'status':'skipped_slow'}
            else:rec=poll(opener,args,slot)
            if rec['status']=='ok':
                t=rec['received_ms']
                if good and t<=good[-1]:rec['status']='clock_not_increasing'
                else:
                    quote.writerow((args.market_id,t,rec['bid'],rec['ask'],rec['ask_size']))
                    good.append(t)
            counts[rec['status']]+=1
            audit.writerow(rec)
            q.flush();f.flush()
            if rec.get('http_status') in (401,403,429):
                counts['not_attempted_after_http_stop']=slots-sum(counts.values())
                break
    gaps=[b-a for a,b in zip(good,good[1:])]
    return dict(slots=slots,usable=len(good),usable_fraction=len(good)/slots,
                statuses=dict(counts),max_gap_ms=max(gaps,default=None),
                median_gap_ms=statistics.median(gaps) if gaps else None,
                interval_s=args.interval,venue_age_limit_ms=args.max_venue_age_ms)

class RecorderTests(unittest.TestCase):
    def book(self,t='1780000000100'):
        return dict(asset_id='9',market='0xab',timestamp=t,
             bids=[dict(price='.3',size='2'),dict(price='.4',size='1')],
             asks=[dict(price='.5',size='20'),dict(price='.42',size='5')])
    def test_top(self):
        status,r=top(self.book(),'0xab','9',1780000000200,3000)
        self.assertEqual(status,'ok')
        self.assertEqual((r['bid'],r['ask'],r['ask_size'],r['venue_age_ms']),(.4,.42,5,100))
    def test_identity(self):
        self.assertEqual(top(self.book(),'0xab','10',1780000000200,3000)[0],'identity_mismatch')
    def test_clock(self):
        self.assertEqual(top(self.book(),'0xab','9',1780000000099,3000)[0],'clock_inverted')
        self.assertEqual(top(self.book(),'0xab','9',1780000010200,3000)[0],'stale_venue')
    def test_invalid_levels(self):
        b=self.book();b['asks'][0]['size']='nan'
        self.assertEqual(top(b,'0xab','9',1780000000200,3000)[0],'bad_book')
    def test_cache(self):
        self.assertFalse(cache_check('0','HIT'))
        self.assertFalse(cache_check('15','MISS'))
        self.assertTrue(cache_check('0','DYNAMIC'))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--self-test',action='store_true')
    p.add_argument('--token')
    p.add_argument('--market-id')
    p.add_argument('--duration',type=int,default=30)
    p.add_argument('--interval',type=float,default=1)
    p.add_argument('--timeout',type=float,default=2)
    p.add_argument('--max-venue-age-ms',type=int,default=3000)
    p.add_argument('--close-s',type=int)
    p.add_argument('--out',type=Path)
    a=p.parse_args()
    if a.self_test:
        return 0 if unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(RecorderTests)).wasSuccessful() else 1
    if not (a.out and re.fullmatch('[0-9]{1,78}',a.token or '') and
        re.fullmatch('0x[0-9a-fA-F]{64}',a.market_id or '') and 1<=a.duration<=300 and
        .5<=a.interval<=60 and .1<=a.timeout<=10 and 1<=a.max_venue_age_ms<=30000 and
        (a.close_s is None or a.close_s*1000>wall_ms())):
        p.error('Provide a public token, condition ID, new output folder, and valid timing.')
    a.market_id=a.market_id.lower()
    try:report=collect(a)
    except OSError as e:p.exit(2,f'Error: {e}\n')
    summary=json.dumps(report,indent=2,allow_nan=False)
    (a.out/'summary.json').write_text(summary+'\n',encoding='utf-8')
    print(summary)
    return 0 if report['usable'] else 3

if __name__=='__main__':
    sys.exit(main())
