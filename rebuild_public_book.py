"""Rebuild a token's top of book from local capture_public_stream.py JSONL."""
import argparse
from collections import Counter
import csv
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sys
import unittest

QUOTE=('market_id','received_ms','bid','ask','ask_size')

def number(x,maximum=None):
    n=Decimal(str(x))
    if not n.is_finite() or n<0 or (maximum is not None and n>maximum):
        raise ValueError('invalid level')
    return n

def sides(rows):
    book={}
    for r in rows:
        p,s=number(r['price'],1),number(r['size'])
        if not s:continue
        if p in book:raise ValueError('duplicate level')
        book[p]=s
    return book

def cursor(data):
    if 'epoch' not in data and 'seq' not in data:
        return None
    epoch, seq = data.get('epoch'), data.get('seq')
    if not isinstance(epoch,str) or not epoch or type(seq) is not int or seq<0:
        raise ValueError('invalid sequence metadata')
    return epoch,seq

class Rebuilder:
    def __init__(self,condition,token,gap_ms=3000):
        self.condition,self.token=condition,token
        self.gap=gap_ms
        self.book=None;self.last=None;self.mono=None;self.venue=None
        self.count=Counter()
        self.session=None;self.cursor=None;self.fault=None
        self.mismatches=[]
    def reject(self,reason):
        if self.book is not None:
            self.fault=reason
        self.book=None;self.cursor=None
        self.count[reason]+=1
    def accept(self,r):
        session=r.get('connection_generation',0)
        if type(session) is not int or session<0 or (self.session is not None and session<self.session):
            return self.reject('invalid_connection_generation')
        if session!=self.session:
            self.book=None;self.cursor=None;self.venue=None
            self.session=session
        e=r['event']
        if e['market'].lower()!=self.condition:
            self.reject('different_market');return None
        t,m,v=(r[k] for k in ('received_ms','received_monotonic_ns','venue_ms'))
        if (not isinstance(t,int) or not isinstance(m,int) or not isinstance(v,int)
            or r.get('clock_status')!='ok' or not 0<=t-v<=3000
            or str(v)!=str(e.get('timestamp'))):
            self.reject('bad_clock');return None
        if self.last is not None and (t<self.last or m<self.mono or (self.venue is not None and v<self.venue)):
            self.reject('non_monotonic');return None
        if self.last is not None and t-self.last>self.gap:
            self.reject('receive_gap')
        self.last,self.mono,self.venue=t,m,v
        try:
            if e['event_type']=='book':
                if e['asset_id']!=self.token:
                    self.reject('different_token');return None
                c=cursor(e)
                if c and self.cursor and c[0]==self.cursor[0] and c[1]<self.cursor[1]:
                    self.count['stale_snapshot']+=1
                    return None
                self.book=sides(e['bids']),sides(e['asks'])
                self.cursor=c;self.fault=None
                self.count['snapshots']+=1
            elif e['event_type']=='price_change':
                if self.book is None:
                    self.count['waiting_for_snapshot']+=1;return None
                changes=e['price_changes']
                if not changes:raise ValueError('empty changes')
                applied=None
                for x in changes:
                    if x['asset_id']!=self.token:raise ValueError('different token')
                    c=cursor(x)
                    if self.cursor is not None:
                        if c is None or c[0]!=self.cursor[0] or c[1]>self.cursor[1]+1:
                            return self.reject('sequence_discontinuity')
                        if c[1]<=self.cursor[1]:
                            self.count['duplicate_sequence']+=1
                            continue
                    self.cursor=c
                    applied=x
                    side=self.book[{'BUY':0,'SELL':1}[x['side']]]
                    p,s=number(x['price'],1),number(x['size'])
                    if s:side[p]=s
                    else:side.pop(p,None)
                self.count['delta_messages']+=1
                # Compare against the last applicable best-price assertion.
                if applied is None:return None
                x=applied
                bids,asks=self.book
                def differs(side, local):
                    stated=x.get(side)
                    return local is not None and stated is not None and number(stated,1)!=local
                bid,ask=max(bids,default=None),min(asks,default=None)
                if differs('best_bid',bid) or differs('best_ask',ask):
                    if len(self.mismatches)<20:
                        self.mismatches.append(dict(received_ms=t,venue_ms=v,
                            local_bid=str(bid) if bid is not None else None,
                            local_ask=str(ask) if ask is not None else None,
                            vendor_bid=x.get('best_bid'),vendor_ask=x.get('best_ask'),
                            changes_in_message=len(changes)))
                    return self.reject('vendor_best_mismatch')
            else:
                self.reject('unexpected_message');return None
            bids,asks=self.book
            if not bids or not asks:
                self.count['empty_side']+=1;return None
            bid,ask=max(bids),min(asks)
            if bid>ask or not ask:
                self.reject('crossed_book');return None
            return self.condition,t,bid,ask,asks[ask]
        except (InvalidOperation,KeyError,ValueError,TypeError,IndexError):
            return self.reject('invalid_book')
    def feed(self,r):
        self.fault=None
        try:return self.accept(r)
        except (KeyError,ValueError,TypeError,AttributeError):
            return self.reject('invalid_record')

def rebuild(src,out,condition,token,start_s=None,end_s=None):
    if (start_s is None)!=(end_s is None) or (start_s is not None and start_s>=end_s):
        raise ValueError('Provide both start and end, in epoch seconds.')
    b=Rebuilder(condition,token)
    bins=set();raw_bins=set();pending=None;ts=None;last_out=None;n=0;first=None;last=None;gaps=0
    out.mkdir(parents=True,exist_ok=False)
    with src.open(encoding='utf-8') as f, (out/'quotes.csv').open('x',newline='',encoding='utf-8') as q:
        w=csv.writer(q);w.writerow(QUOTE)
        def emit(row):
            nonlocal n,first,last,gaps,last_out
            if row is None:return
            stamp=row[1]
            if start_s is not None and not start_s*1000<=stamp<end_s*1000:return
            if last_out is not None and stamp<=last_out:return
            if last is not None:gaps=max(gaps,stamp-last)
            if first is None:first=stamp
            last=last_out=stamp;n+=1
            bins.add(stamp//1000);w.writerow(row)
        for line in f:
            try:r=json.loads(line)
            except ValueError:
                b.reject('invalid_json');pending=None;continue
            if not isinstance(r,dict):
                b.reject('invalid_record');pending=None;continue
            now=r.get('received_ms')
            if not isinstance(now,int):
                b.reject('invalid_record');pending=None;continue
            if r.get('clock_status')=='ok' and (start_s is None or start_s*1000<=now<end_s*1000):
                raw_bins.add(now//1000)
            if ts is not None and now>ts:emit(pending)
            pending=b.feed(r);ts=now
        emit(pending)
    span=(end_s-start_s) if start_s is not None else None
    report=dict(quotes=n,first_received_ms=first,last_received_ms=last,
                bins_with_quotes=len(bins),raw_clock_ok_bins=len(raw_bins),expected_bins=span,
                event_bin_fraction=len(bins)/span if span else None,
                start_gap_ms=first-start_s*1000 if span and first is not None else None,
                end_gap_ms=end_s*1000-last if span and last is not None else None,
                max_interquote_gap_ms=gaps if n>1 else None,counts=dict(b.count),
                mismatch_examples=b.mismatches)
    (out/'summary.json').write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')
    return report

class RebuildTests(unittest.TestCase):
    epoch=1796948223000
    def record(self,event,t,**kv):
        return dict(clock_status='ok',received_ms=self.epoch+t,received_monotonic_ns=t*1000000,
                    venue_ms=self.epoch+t-1,event=dict(event_type=event,market='m',
                    timestamp=str(self.epoch+t-1),**kv))
    def snap(self,t):
        return self.record('book',t,asset_id='1',bids=[{'price':'.4','size':'5'}],
                          asks=[{'price':'.5','size':'7'},{'price':'.6','size':'9'}])
    def delta(self,t,best='.6'):
        return self.record('price_change',t,price_changes=[
             {'asset_id':'1','side':'SELL','price':'.5','size':'0','best_ask':best}])
    def test_delta_removal_updates_top(self):
        b=Rebuilder('m','1')
        self.assertEqual(b.feed(self.snap(1))[3],Decimal('.5'))
        self.assertEqual(b.feed(self.delta(2))[3:],(Decimal('.6'),Decimal('9')))
    def test_mismatch_requires_fresh_snapshot(self):
        b=Rebuilder('m','1');b.feed(self.snap(1))
        self.assertIsNone(b.feed(self.delta(2,'.7')))
        self.assertIsNone(b.feed(self.delta(3)))
        self.assertIsNotNone(b.feed(self.snap(4)))
    def test_gap_invalidates_book(self):
        b=Rebuilder('m','1');b.feed(self.snap(1))
        self.assertIsNone(b.feed(self.delta(4002)))
        self.assertEqual(b.count['receive_gap'],1)
    def versioned(self,record,seq,epoch='publisher-a'):
        e=record['event']
        (e if e['event_type']=='book' else e['price_changes'][0]).update(epoch=epoch,seq=seq)
        return record

    def test_reconnect_drops_deltas_until_fresh_anchor(self):
        b=Rebuilder('m','1')
        self.assertIsNotNone(b.feed(self.snap(1)))
        self.assertIsNone(b.feed(dict(self.delta(2),connection_generation=1)))
        self.assertIsNotNone(b.feed(dict(self.snap(3),connection_generation=1)))
        self.assertIsNone(b.feed(dict(self.snap(4),connection_generation=0)))
        self.assertIsNone(b.book)

    def test_cached_anchor_then_gap_and_recovery(self):
        b=Rebuilder('m','1')
        self.assertIsNotNone(b.feed(self.snap(1)))
        self.assertIsNotNone(b.feed(self.versioned(self.delta(2),41)))
        self.assertIsNone(b.feed(self.versioned(self.delta(3),41)))
        self.assertEqual(b.count['duplicate_sequence'],1)
        self.assertIsNone(b.feed(self.versioned(self.delta(4),43)))
        self.assertEqual(b.fault,'sequence_discontinuity')
        self.assertIsNone(b.feed(self.versioned(self.delta(5),44)))
        self.assertIsNotNone(b.feed(self.snap(6)))
        self.assertIsNotNone(b.feed(self.versioned(self.delta(7),77,'publisher-b')))

    def test_stale_snapshot_does_not_regress_cursor(self):
        b=Rebuilder('m','1')
        b.feed(self.versioned(self.snap(1),5))
        self.assertIsNone(b.feed(self.versioned(self.snap(2),4)))
        self.assertEqual(b.count['stale_snapshot'],1)
        self.assertIsNotNone(b.feed(self.versioned(self.delta(3),6)))

    def test_epoch_change_and_lost_metadata_invalidate(self):
        for delta in (self.delta(2),self.versioned(self.delta(2),6,'publisher-b')):
            with self.subTest(delta=delta):
                b=Rebuilder('m','1')
                b.feed(self.versioned(self.snap(1),5))
                self.assertIsNone(b.feed(delta))
                self.assertEqual(b.fault,'sequence_discontinuity')

    def test_reject_nonmonotonic(self):
        b=Rebuilder('m','1');b.feed(self.snap(2))
        self.assertIsNone(b.feed(self.delta(1)))
        self.assertEqual(b.count['non_monotonic'],1)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--self-test',action='store_true')
    p.add_argument('--input',type=Path);p.add_argument('--out',type=Path)
    p.add_argument('--market-id');p.add_argument('--token')
    p.add_argument('--start-s',type=int);p.add_argument('--end-s',type=int)
    a=p.parse_args()
    if a.self_test:
        return 0 if unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(RebuildTests)).wasSuccessful() else 1
    if not(a.input and a.out and a.market_id and a.token):p.error('Specify input, output, market and token')
    try:r=rebuild(a.input,a.out,a.market_id.lower(),a.token,a.start_s,a.end_s)
    except (OSError,ValueError) as e:p.exit(2,f'Error: {e}\n')
    print(json.dumps(r,indent=2))
    return 0 if r['quotes'] else 3

if __name__=='__main__':sys.exit(main())
