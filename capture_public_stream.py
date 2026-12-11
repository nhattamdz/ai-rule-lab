"""Bounded capture of a public market stream, with separate exchange/receive clocks.

This is a raw data recorder, not a strategy or an execution connector. Its only
outbound messages are a single public market subscription and PING. It writes
local audit data; no trades, private API credentials, or automatic uploads.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
import sys
import time
import unittest

URL='wss://ws-subscriptions-clob.polymarket.com/ws/market'

def scope(e,condition,token):
    if not isinstance(e,dict) or str(e.get('market','')).lower()!=condition:return None
    if e.get('event_type')=='book' and e.get('asset_id')==token:
        return {k:e[k] for k in ('event_type','market','asset_id','timestamp','bids','asks') if k in e}
    if e.get('event_type')=='price_change' and isinstance(e.get('price_changes'),list):
        changes=[{k:x[k] for k in ('asset_id','side','price','size','best_bid','best_ask') if k in x}
                 for x in e['price_changes'] if isinstance(x,dict) and x.get('asset_id')==token]
        if changes:return dict(event_type='price_change',market=condition,
                               timestamp=e.get('timestamp'),price_changes=changes)
    return None

def wrapped(e,receive,mono):
    s=str(e.get('timestamp'))
    venue=int(s) if re.fullmatch('[0-9]{13}',s) else None
    skew=receive-venue if venue is not None else None
    status='invalid_venue_time' if venue is None else (
            'venue_after_receive' if skew<0 else ('venue_delay_over_3s' if skew>3000 else 'ok'))
    return dict(received_ms=receive,received_monotonic_ns=mono,venue_ms=venue,
                venue_age_ms=skew,clock_status=status,event=e)

def capture(args):
    from websockets.sync.client import connect
    args.out.mkdir(parents=True,exist_ok=False)
    stats=Counter(); clocks=Counter()
    # Coverage counts 1-second bins with at least one valid scoped event.
    # Silence can mean no update, not necessarily a dropped connection.
    bins=set(); reason='duration_elapsed'
    with (args.out/'stream.jsonl').open('x',encoding='utf-8') as file:
        try:
            with connect(URL,open_timeout=10,close_timeout=2,ping_interval=None,
                         max_size=1048576) as ws:
                ws.send(json.dumps({'assets_ids':[args.token],'type':'market'}))
                start=time.monotonic()
                next_ping=start+10
                while True:
                    now=time.monotonic()
                    if now-start>=args.duration:break
                    if args.close_s is not None and time.time()>=args.close_s:
                        reason='market_close';break
                    if sum(stats[k] for k in ('book','price_change'))>=args.max_events:
                        reason='event_cap';break
                    if now>=next_ping:
                        ws.send('PING')
                        next_ping=now+10
                    remaining=min(args.duration-(now-start),next_ping-now,1.0)
                    if remaining<=0:continue
                    try:frame=ws.recv(timeout=remaining)
                    except TimeoutError:stats['receive_idle']+=1;continue
                    receive=time.time_ns()//1000000;mono=time.monotonic_ns()
                    if args.close_s is not None and receive>=args.close_s*1000:
                        reason='market_close';break
                    if frame=='PONG' or frame==b'PONG':
                        stats['pong']+=1;continue
                    try:batch=json.loads(frame)
                    except (ValueError,TypeError):stats['non_json']+=1;continue
                    for original in batch if isinstance(batch,list) else [batch]:
                        e=scope(original,args.market_id,args.token)
                        if e is None:continue
                        if sum(stats[k] for k in ('book','price_change'))>=args.max_events:
                            reason='event_cap';break
                        record=wrapped(e,receive,mono)
                        stats[e['event_type']]+=1;clocks[record['clock_status']]+=1
                        if record['clock_status']=='ok':bins.add(int(mono/1e9-start))
                        file.write(json.dumps(record,separators=(',',':'))+'\n')
        except Exception as e:
            reason=type(e).__name__
            stats['connection_stopped']+=1
    return dict(requested_seconds=args.duration,bins_with_valid_events=len(bins),
                events=dict(stats),clock_status=dict(clocks),stopped=reason)

class Tests(unittest.TestCase):
    def test_token_scope(self):
        e={'event_type':'price_change','market':'abc','timestamp':'1780000000000',
           'price_changes':[{'asset_id':'9','size':'1'},{'asset_id':'8','size':'2'}]}
        self.assertEqual(scope(e,'abc','9')['price_changes'],[{'asset_id':'9','size':'1'}])
        self.assertIsNone(scope(e,'wrong','9'))
    def test_clock(self):
        e={'timestamp':'1780000000050'}
        self.assertEqual(wrapped(e,1780000000040,5)['clock_status'],'venue_after_receive')
        self.assertEqual(wrapped(e,1780000000150,5)['venue_age_ms'],100)
    def test_unknown_events_ignored(self):
        self.assertIsNone(scope({'market':'abc','event_type':'unknown','asset_id':'9'},'abc','9'))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--self-test',action='store_true')
    p.add_argument('--token')
    p.add_argument('--market-id')
    p.add_argument('--close-s',type=int)
    p.add_argument('--duration',type=int,default=20)
    p.add_argument('--max-events',type=int,default=30000)
    p.add_argument('--out',type=Path)
    a=p.parse_args()
    if a.self_test:return 0 if unittest.TextTestRunner().run(
                unittest.defaultTestLoader.loadTestsFromTestCase(Tests)).wasSuccessful() else 1
    if not(a.out and re.fullmatch('[0-9]{1,78}',a.token or '') and
        re.fullmatch('0x[0-9a-fA-F]{64}',a.market_id or '') and
        1<=a.duration<=300 and 1<=a.max_events<=100000 and
        (a.close_s is None or a.close_s>time.time())):
        p.error('Provide a public token, condition ID, new output folder and valid timing.')
    a.market_id=a.market_id.lower()
    try:r=capture(a)
    except (OSError,ImportError) as e:p.exit(2,f'Error: {e}\n')
    summary=json.dumps(r,indent=2)
    (a.out/'summary.json').write_text(summary+'\n',encoding='utf-8')
    print(summary)
    return 0 if r['events'].get('book') and r['bins_with_valid_events'] else 3

if __name__=='__main__':
    sys.exit(main())
