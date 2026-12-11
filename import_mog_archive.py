"""Translate local MogBot book files and a public Gamma market export into replay inputs."""
import argparse
from collections import Counter
import csv
from datetime import date, datetime, timezone
import gzip
import json
import math
from pathlib import Path
import re
from replay import BOOK, PLAN

def time_utc(s):
    t=datetime.fromisoformat(s.replace('Z','+00:00'))
    if t.tzinfo is None:raise ValueError('Timezone required')
    return t.timestamp()

def metadata(rows,slug,start):
    r=rows.get(slug)
    if not r or not (r['closed'] is True and r.get('resolutionStatus')=='resolved'):
        raise ValueError('unverified settlement')
    outcomes=json.loads(r['outcomes'])
    tokens=json.loads(r['clobTokenIds'])
    prices=list(map(float,json.loads(r['outcomePrices'])))
    if (outcomes!=['Up','Down'] or len(tokens)!=2 or len(set(tokens))!=2 or
        prices not in ([0,1],[1,0]) or time_utc(r['eventStartTime'])!=start or
        time_utc(r['endDate'])!=start+300 or time_utc(r['closedTime'])<start+300):
        raise ValueError('market metadata mismatch')
    fee=r['feeSchedule']
    if not(r.get('feesEnabled') is True and fee['exponent']==1 and 0<=float(fee['rate'])<=1):
        raise ValueError('unsupported fees')
    # ClosedTime is a conservative proxy after padding, not a timestamp from a
    # resolution message. The adapter requires final binary payouts as well.
    return (str(tokens[0]),r['conditionId'].lower(),
            math.ceil(time_utc(r['closedTime']))+1800,prices[0],float(fee['rate']))

def parse_book(r,token,condition,start,c):
    if r.get('event_type')!='book' or str(r.get('asset_id'))!=token:
        return None
    p=r['payload']
    if str(p['asset_id'])!=token or p['market'].lower()!=condition:
        c['book_market_mismatch']+=1
        return None
    t=int(r['received_at_ms']);venue=int(p['timestamp'])
    if not start*1000<=t<(start+300)*1000:return None
    c['matching_book']+=1
    if not 0<=t-venue<=3000:
        c['book_clock_rejected']+=1
        return None
    bids=[float(x['price']) for x in p['bids'] if float(x['size'])>0]
    asks=[(float(x['price']),float(x['size'])) for x in p['asks'] if float(x['size'])>0]
    if not bids or not asks:
        c['book_empty_side']+=1
        return None
    bid=max(bids);ask=min(x[0] for x in asks)
    size=sum(q for px,q in asks if px==ask)
    if not (0<=bid<=ask<=1 and ask>0 and size>0 and all(map(math.isfinite,(bid,ask,size)))):
        c['book_invalid_price']+=1
        return None
    return t,bid,ask,size

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',required=True)
    p.add_argument('--symbol',required=True,help='One archived market family')
    p.add_argument('--archive',type=Path,required=True)
    p.add_argument('--gamma',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    try:
        if not re.fullmatch('[a-z0-9]+',a.symbol):raise ValueError('Invalid symbol')
        start=int(datetime.combine(date.fromisoformat(a.date),datetime.min.time(),timezone.utc).timestamp())
        source=json.loads(a.gamma.read_text(encoding='utf-8'))
        d={r['slug']:r for r in source}
        if len(d)!=len(source):raise ValueError('Duplicate Gamma slug')
        a.out.mkdir(parents=True,exist_ok=True)
        counts=Counter()
        with (a.out/'opportunities.csv').open('w',encoding='utf-8',newline='') as po, (
                a.out/'quotes.csv').open('w',encoding='utf-8',newline='') as qo:
            plans,quotes=csv.writer(po),csv.writer(qo)
            plans.writerow(PLAN);quotes.writerow(BOOK)
            for t in range(start,start+86400,300):
                counts['expected_markets']+=1
                slug=f'{a.symbol}-updown-5m-{t}'
                file=a.archive/f'{a.symbol}_{t}.jsonl.gz'
                try: token,cond,k,y,fee=metadata(d,slug,t)
                except (ValueError,KeyError,TypeError):token=None;cond=None;k=y='';fee=0
                if token is None:counts['metadata_unverified']+=1
                plans.writerow((slug,t+60,t+300,k,y,fee))
                if not file.exists():counts['file_missing']+=1;continue
                if token is None:continue
                book={};conflicts=set()
                try:
                    with gzip.open(file,'rt',encoding='utf-8') as f:
                        for line in f:
                            row=parse_book(json.loads(line),token,cond,t,counts)
                            if row is None:continue
                            off=row[0]
                            if off in book and book[off]!=row:conflicts.add(off)
                            book[off]=row
                except (OSError,EOFError,ValueError,KeyError,TypeError):
                    counts['file_unusable']+=1
                    continue
                for off in sorted(book.keys()-conflicts):
                    quotes.writerow((slug,*book[off]));counts['exported_quotes']+=1
                if book.keys()-conflicts:counts['markets_with_quotes']+=1
                counts['conflicting_clock']+=len(conflicts)
        report=dict(data='local_archive',decision_offset_s=60,label_buffer_s=1800,**counts)
        (a.out/'import_summary.json').write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')
        print(json.dumps(report,indent=2))
    except (ValueError,OSError,KeyError,TypeError) as e:p.exit(2,f'Error: {e}\n')

if __name__=='__main__':main()
