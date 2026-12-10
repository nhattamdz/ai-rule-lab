"""Offline binary-market snapshot replay for a fixed buy-and-hold action."""
import argparse
import bisect
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import random
import sys

BOOK = ('market_id','received_ms','bid','ask','ask_size')
PLAN = ('market_id','decision_s','close_s','known_s','payout','fee_rate')
FEATURES = ('x_liquidity','x_spread','x_movement','x_price','x_time_to_close')
LEARN = ('decision_s','known_s','net_pnl',*FEATURES)
AUDIT = ('market_id','decision_s','status','reason','decision_quote_ms','execution_quote_ms',
         'buy_price','fee','payout','known_s','net_pnl')

def read_csv(path, columns):
    with Path(path).open(newline='',encoding='utf-8-sig') as f:
        r=csv.DictReader(f)
        actual=r.fieldnames or []
        if not set(columns)<=set(actual) or len(actual)!=len(set(actual)):
            raise ValueError(f'{path}: columns required: {", ".join(columns)}')
        for n,row in enumerate(r,2):
            if None in row or any(row[k] is None for k in columns):
                raise ValueError(f'{path}:{n}: irregular column count')
            yield n,row

def read_book(path):
    books=defaultdict(dict)
    for n,r in read_csv(path,BOOK):
        try:
            m=r['market_id'].strip()
            ts=int(r['received_ms'])
            bid,ask,size=(float(r[k]) for k in BOOK[2:])
            if not (m and ts>=0 and all(map(math.isfinite,(bid,ask,size)))
                    and 0<=bid<=ask<=1 and ask>0 and size>=0 and ts not in books[m]):
                raise ValueError()
            books[m][ts]=(bid,ask,size)
        except (ValueError,TypeError):
            raise ValueError(f'{path}:{n}: invalid or duplicate quote') from None
    return {m:(sorted(q),q) for m,q in books.items()}

def read_plan(path):
    seen_m=set()
    seen_t=set()
    for n,r in read_csv(path,PLAN):
        try:
            m=r['market_id'].strip()
            t,c=int(r['decision_s']),int(r['close_s'])
            k=int(r['known_s']) if r['known_s'].strip() else None
            y=float(r['payout']) if r['payout'].strip() else None
            rate=float(r['fee_rate'])
            if not (m and 0<=t<c and m not in seen_m and t not in seen_t and
                    (k is None)==(y is None) and (k is None or k>=c) and
                    (y is None or y in (0.,1.)) and 0<=rate<=1):
                raise ValueError()
            seen_m.add(m);seen_t.add(t)
        except (ValueError,TypeError):
            raise ValueError(f'{path}:{n}: invalid plan, settlement, or duplicate market/time') from None
        yield m,t,c,k,y,rate

def simulate(plan, book, a):
    m,t,c,k,y,rate=plan
    au={'market_id':m,'decision_s':t}
    def finish(status,reason,label=None,known=None,features=None):
        au.update(status=status,reason=reason,known_s=known,net_pnl=label)
        return au, None if label is None else (t,known,label,*features)
    stamps,q=book
    ms=t*1000
    i=bisect.bisect_right(stamps,ms)-1
    if i<0 or ms-stamps[i]>a.max_quote_age_ms:
        return finish('missing','decision_quote_missing_or_stale')
    d=stamps[i]
    bid,ask,_=q[d]
    au['decision_quote_ms']=d
    # x_movement compares with a pre-decision quote approximately lookback_ms earlier.
    look=ms-a.lookback_ms
    j=bisect.bisect_right(stamps,look)-1
    if j<0 or look-stamps[j]>a.max_quote_age_ms:
        return finish('missing','lookback_quote_missing_or_stale')
    old_bid,old_ask,_=q[stamps[j]]
    features=(q[d][2],ask-bid,(bid+ask-old_bid-old_ask)/2,ask,c-t)
    target=ms+a.delay_ms
    if target>=c*1000:
        return finish('no_fill','arrives_after_close',0.,max(t+1,c),features)
    j=bisect.bisect_left(stamps,target)
    if j==len(stamps) or stamps[j]-target>a.max_wait_ms or stamps[j]>=c*1000:
        return finish('missing','execution_quote_missing_or_stale')
    ex=stamps[j]
    au['execution_quote_ms']=ex
    _,offer,size=q[ex]
    price=offer+a.adverse_bps/10000
    know_miss=max(t+1,(ex+999)//1000)
    if price>min(1.,ask+a.cap_bps/10000)+1e-12:
        return finish('no_fill','price_above_cap',0.,know_miss,features)
    if size<a.shares:
        return finish('no_fill','insufficient_top_level_size',0.,know_miss,features)
    au['buy_price']=round(price,10)
    fee=a.shares*rate*price*(1-price)
    au['fee']=round(fee,10)
    if y is None:
        return finish('missing','settlement_missing')
    au['payout']=y
    return finish('filled','held_to_settlement',round(a.shares*(y-price)-fee,10),k,features)

def write(path,header,rows):
    with path.open('w',newline='',encoding='utf-8') as f:
        w=csv.writer(f);w.writerow(header);w.writerows(rows)

def make_demo(out):
    rng=random.Random(17)
    books,plans=[],[]
    for i in range(600):
        m=f'SYNTH_{i:04d}'
        t=1800000000+120*i
        deep=rng.random()>.45
        ask=rng.randint(42,52)/100
        spread=.02 if deep else .055
        size=25 if deep else 4
        y=int(rng.random()<(.70 if deep else .36))
        plans.append((m,t,t+50,'','',.02) if i%31==0 else (m,t,t+50,t+65,y,.02))
        books.extend(((m,t*1000-5000,ask-spread-.015,ask-.015,size),
                      (m,t*1000,ask-spread,ask,size)))
        if i%19:
            offer=ask+(.025 if i%11==0 else 0)
            books.append((m,t*1000+1000,offer-spread,offer,0 if i%13==0 else size))
    p,b=out/'demo_opportunities.csv',out/'demo_quotes.csv'
    write(p,PLAN,plans);write(b,BOOK,books)
    return p,b

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--demo',action='store_true')
    p.add_argument('--quotes');p.add_argument('--opportunities');p.add_argument('--out',default='playback')
    for option,default in (('delay-ms',1000),('max-wait-ms',500),('max-quote-age-ms',500),
                           ('lookback-ms',5000),('cap-bps',100),('adverse-bps',5)):
        p.add_argument('--'+option,type=int,default=default)
    p.add_argument('--shares',type=float,default=1.)
    a=p.parse_args()
    if (a.demo and (a.quotes or a.opportunities)) or (not a.demo and not (a.quotes and a.opportunities)):
        p.error('Use either --demo or both --quotes and --opportunities.')
    if not (a.delay_ms>0 and a.max_wait_ms>=0 and a.max_quote_age_ms>=0 and
            a.lookback_ms>0 and 0<=a.cap_bps<=10000 and 0<=a.adverse_bps<=10000
            and math.isfinite(a.shares) and a.shares>0):
        p.error('Invalid simulator settings.')
    out=Path(a.out)
    try:
        out.mkdir(parents=True,exist_ok=True)
        opportunity,quotes=make_demo(out) if a.demo else (Path(a.opportunities),Path(a.quotes))
        books=read_book(quotes)
        pairs=sorted(read_plan(opportunity),key=lambda z:z[1])
        if not pairs:raise ValueError('No opportunities found.')
        if not a.demo and any((out/n).resolve() in {quotes.resolve(),opportunity.resolve()}
                    for n in ('learning.csv','audit.csv','summary.json')):
            raise ValueError('Output would overwrite an input file.')
        audit,labels=[],[]
        for plan in pairs:
            rec,row=simulate(plan,books.get(plan[0],([],{})),a)
            audit.append(rec)
            if row is not None:labels.append(row)
        write(out/'learning.csv',LEARN,labels)
        write(out/'audit.csv',AUDIT,([r.get(k,'') for k in AUDIT] for r in audit))
        summary={'data':'synthetic_demo' if a.demo else 'local_unverified_csv','opportunities':len(pairs),
                 'learning_rows':len(labels),'statuses':dict(Counter(r['status'] for r in audit)),
                 'reasons':dict(Counter(r['reason'] for r in audit)),
                 'settings':{k:v for k,v in vars(a).items() if k not in ('quotes','opportunities','out')}}
        report=json.dumps(summary,indent=2)
        (out/'summary.json').write_text(report+'\n',encoding='utf-8')
        print(report)
    except (ValueError,OSError) as e:p.exit(2,f'Error: {e}\n')

if __name__=='__main__':main()
