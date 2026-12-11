"""Bounded capture of a public market stream, with separate exchange/receive clocks.

This is a raw data recorder, not a strategy or an execution connector. Its only
outbound messages are public market subscriptions and PING. It writes
local audit data; no trades, private API credentials, or automatic uploads.
On a detected integrity fault, reconnect rather than stitching a REST snapshot
into the stream. A new connection generation requires a new valid book.
A brief grace period allows market snapshots already in flight to land
before reopening the socket. Reconnect attempts are capped at five.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import re
import sys
import time
import unittest

from rebuild_public_book import Rebuilder

URL='wss://ws-subscriptions-clob.polymarket.com/ws/market'

def scope(e,condition,token):
    if not isinstance(e,dict) or str(e.get('market','')).lower()!=condition:return None
    if e.get('event_type')=='book' and e.get('asset_id')==token:
        return {k:e[k] for k in ('event_type','market','asset_id','timestamp','bids','asks','epoch','seq') if k in e}
    if e.get('event_type')=='price_change' and isinstance(e.get('price_changes'),list):
        changes=[{k:x[k] for k in ('asset_id','side','price','size','best_bid','best_ask','epoch','seq') if k in x}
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

def capture(args, connector=None):
    if connector is None:
        from websockets.sync.client import connect
        connector=connect
    args.out.mkdir(parents=True,exist_ok=False)
    stats=Counter(); clocks=Counter(); recovery=Counter()
    # Match the UTC receive-time bins used by offline replay.
    bins=set(); reason='duration_elapsed'
    start=time.monotonic()
    recoveries=0
    generation=0
    outage_since=None
    fault_generation=None
    longest_recovery_ms=None
    book=Rebuilder(args.market_id,args.token)

    def stop_reason():
        if args.close_s is not None and time.time()>=args.close_s:return 'market_close'
        if time.monotonic()-start>=args.duration:return 'duration_elapsed'
        if stats['book']+stats['price_change']>=args.max_events:return 'event_cap'

    with (args.out/'stream.jsonl').open('x',encoding='utf-8') as file:
        while not (reason:=stop_reason()):
            reconnect=False
            try:
                left=args.duration-(time.monotonic()-start)
                if args.close_s is not None:left=min(left,args.close_s-time.time())
                if left<=0:continue
                with connector(URL,open_timeout=min(10,left),close_timeout=1,ping_interval=None,
                               max_size=1048576) as ws:
                    ws.send(json.dumps({'assets_ids':[args.token],'type':'market'}))
                    generation+=1
                    next_ping=time.monotonic()+10
                    anchor_deadline=next_ping-2
                    while not (reason:=stop_reason()):
                        now=time.monotonic()
                        if (outage_since is not None and fault_generation==generation
                                and now>=outage_since/1e9+.05):
                            reconnect=True
                            break
                        if now>=anchor_deadline and (book.session!=generation or book.book is None):
                            recovery['snapshot_timeout']+=1
                            reconnect=True
                            break
                        if now>=next_ping:
                            ws.send('PING')
                            next_ping=now+10
                        remaining=min(args.duration-(now-start),next_ping-now,1.0)
                        if args.close_s is not None:remaining=min(remaining,args.close_s-time.time())
                        if outage_since is not None and fault_generation==generation:
                            remaining=min(remaining,outage_since/1e9+.05-now)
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
                            if (reason:=stop_reason()):break
                            e=scope(original,args.market_id,args.token)
                            if e is None:continue
                            record=wrapped(e,receive,mono)
                            record['connection_generation']=generation
                            stats[e['event_type']]+=1;clocks[record['clock_status']]+=1
                            if record['clock_status']=='ok':bins.add(receive//1000)
                            file.write(json.dumps(record,separators=(',',':'))+'\n')
                            book.feed(record)
                            if outage_since is not None and book.book is not None:
                                elapsed=(mono-outage_since)//1000000
                                longest_recovery_ms=max(longest_recovery_ms or 0,elapsed)
                                kind=('snapshots_after_reconnect' if generation!=fault_generation
                                      else 'snapshots_during_grace')
                                stats[kind]+=1
                                outage_since=None
                            if book.fault is not None:
                                recovery[book.fault]+=1
                                if outage_since is None:
                                    outage_since=mono
                                    fault_generation=generation
                        if reason or reconnect:break
            except (OSError, EOFError) as e:
                stats['connection_errors']+=1
                reason=type(e).__name__
                reconnect=True
            except Exception as e:
                # A clean or abnormal WebSocket close also ends the generation.
                from websockets.exceptions import ConnectionClosed
                if not isinstance(e,ConnectionClosed):raise
                stats['connection_errors']+=1
                reason=type(e).__name__
                reconnect=True
            if not reconnect:break
            if recoveries>=5:
                reason='reconnect_cap'
                break
            recoveries+=1
            if outage_since is None:
                outage_since=time.monotonic_ns()
                fault_generation=generation
            file.flush()
            if not stop_reason():time.sleep(.25)
    return dict(requested_seconds=args.duration,bins_with_valid_events=len(bins),
                events=dict(stats),clock_status=dict(clocks),stopped=reason,
                reconnect_attempts=recoveries,recovery_reasons=dict(recovery),
                longest_snapshot_recovery_ms=longest_recovery_ms,
                recovery_pending=outage_since is not None)

class Tests(unittest.TestCase):
    def test_token_scope(self):
        e={'event_type':'price_change','market':'abc','timestamp':'1780000000000',
           'price_changes':[{'asset_id':'9','size':'1'},{'asset_id':'8','size':'2'}]}
        self.assertEqual(scope(e,'abc','9')['price_changes'],[{'asset_id':'9','size':'1'}])
        self.assertIsNone(scope(e,'wrong','9'))
    def test_preserves_sequence_and_scopes_per_token(self):
        raw={'event_type':'price_change','market':'abc','timestamp':'1780000000000',
             'price_changes':[{'asset_id':'9','seq':42,'epoch':'a'},
                              {'asset_id':'8','seq':42,'epoch':'a'}]}
        self.assertEqual(scope(raw,'abc','9')['price_changes'],
                         [{'asset_id':'9','seq':42,'epoch':'a'}])
        raw.update(event_type='book',asset_id='9',epoch='a',seq=41)
        self.assertEqual(scope(raw,'abc','9')['seq'],41)

    def test_capture_reconnect_and_offline_replay(self):
        from rebuild_public_book import rebuild
        fixed={'market':'abc','asset_id':'9'}
        snap=dict(fixed,event_type='book',bids=[dict(price='.4',size='5')],
                  asks=[dict(price='.5',size='7'),dict(price='.6',size='8')])
        gap=dict(market='abc',event_type='price_change',price_changes=[
                 dict(asset_id='9',side='SELL',price='.5',size='0',best_ask='.7')])
        sent=[]
        batches=iter([[snap,gap],[gap,snap]])

        class FakeSocket:
            def __enter__(self):return self
            def __exit__(self,*exc):pass
            def send(self,msg):sent.append(json.loads(msg))
            def recv(self,timeout):
                # Separate quote timestamps to exercise the offline writer.
                event=next(self.events,None)
                if event is None:
                    time.sleep(timeout)
                    raise TimeoutError()
                time.sleep(.003)
                batch=event if isinstance(event,list) else [event]
                return json.dumps([dict(x,timestamp=str(time.time_ns()//1000000)) for x in batch])

        def connector(*args,**kwargs):
            ws=FakeSocket()
            ws.events=iter(next(batches))
            return ws

        with TemporaryDirectory() as d:
            path=Path(d)
            args=SimpleNamespace(out=path/'raw',market_id='abc',token='9',
                                 close_s=None,duration=10,max_events=4)
            result=capture(args,connector)
            self.assertEqual(result['stopped'],'event_cap')
            self.assertEqual(result['reconnect_attempts'],1)
            self.assertEqual(result['events']['snapshots_after_reconnect'],1)
            self.assertEqual(result['recovery_reasons'],{'vendor_best_mismatch':1})
            self.assertFalse(result['recovery_pending'])
            self.assertEqual(sent,[{'assets_ids':['9'],'type':'market'}]*2)
            replay=rebuild(args.out/'stream.jsonl',path/'replay','abc','9')
            self.assertEqual(replay['counts']['waiting_for_snapshot'],1)
            self.assertEqual(replay['quotes'],2)
        sent.clear()
        batches=iter([[snap,[gap,snap]]])
        with TemporaryDirectory() as d:
            path=Path(d)
            args=SimpleNamespace(out=path/'raw',market_id='abc',token='9',
                                 close_s=None,duration=10,max_events=3)
            result=capture(args,connector)
            self.assertEqual(result['reconnect_attempts'],0)
            self.assertEqual(result['events']['snapshots_during_grace'],1)
            self.assertFalse(result['recovery_pending'])
            self.assertEqual(len(sent),1)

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
