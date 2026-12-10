"""Check replay outputs before training. No network or execution integration."""
import argparse
import csv
import json
import math
from collections import Counter
from pathlib import Path

FEATURES=('x_liquidity','x_spread','x_movement','x_price','x_time_to_close')
STATES=('filled','no_fill','missing')

def load(path, required):
    with path.open(newline='',encoding='utf-8-sig') as f:
        reader=csv.DictReader(f)
        names=reader.fieldnames or []
        if not set(required).issubset(names) or len(set(names))!=len(names):
            raise ValueError(f'{path.name}: invalid header; required {", ".join(required)}')
        for line,row in enumerate(reader,2):
            if None in row or any(row[k] is None for k in required):
                raise ValueError(f'{path.name}:{line}: inconsistent columns')
            yield row

def check(folder, max_missing=.10, min_labels=150, min_split_labels=20):
    folder=Path(folder)
    audit,learning={},{}
    for row in load(folder/'audit.csv',('decision_s','status','reason','known_s','net_pnl','market_id')):
        t=int(row['decision_s'])
        s=row['status']
        if t<0 or t in audit or s not in STATES or not row['reason'].strip() or not row['market_id'].strip():
            raise ValueError(f'audit.csv: invalid or duplicate opportunity at {t}')
        audit[t]=row
    if not audit:
        raise ValueError('audit.csv has no opportunities')
    if len({r['market_id'] for r in audit.values()})!=len(audit):
        raise ValueError('audit.csv: each market must appear once')
    for row in load(folder/'learning.csv',('decision_s','known_s','net_pnl',*FEATURES)):
        t=int(row['decision_s'])
        k=int(row['known_s'])
        p=float(row['net_pnl'])
        if t not in audit or t in learning or k<=t or not all(
                math.isfinite(x) for x in (p,*(float(row[c]) for c in FEATURES))):
            raise ValueError(f'learning.csv: invalid, unmatched or duplicate label at {t}')
        learning[t]=(k,p)
    for t,row in audit.items():
        s=row['status']
        if s=='missing':
            if t in learning or row['known_s'].strip() or row['net_pnl'].strip():
                raise ValueError(f'Missing opportunity has a label at {t}')
            continue
        if (t not in learning or
            learning[t]!=(int(row['known_s']),float(row['net_pnl'])) or
            (s=='no_fill' and learning[t][1]!=0)):
            raise ValueError(f'Audit and learning labels disagree at {t}')
    times=sorted(audit)
    lt=sorted(learning)
    # Match rule_lab.py boundaries; use the audit rows to measure missingness.
    boundaries=(lt[len(lt)*6//10],lt[len(lt)*8//10]) if len(lt)>=3 else None
    fail=[]
    def measure(name,ts,end=None):
        counts=Counter(audit[t]['status'] for t in ts)
        n=len(ts)
        m=counts['missing']/n if n else None
        retained=sum(t in learning and (end is None or learning[t][0]<end) for t in ts)
        if m is None or m>max_missing:
            fail.append(f'{name}: missing above limit or empty')
        if name!='all' and retained<min_split_labels:
            fail.append(f'{name}: fewer than {min_split_labels} labels after cutoff')
        return dict(opportunities=n,missing=counts['missing'],no_fill=counts['no_fill'],
                    filled=counts['filled'],missing_rate=m,retained_labels=retained)
    result={'all':measure('all',times)}
    if len(lt)<min_labels:fail.append(f'all: fewer than {min_labels} labeled rows')
    if boundaries:
        a,b=boundaries
        result.update(train=measure('train',[t for t in times if t<a],a),
                      validation=measure('validation',[t for t in times if a<=t<b],b),
                      test=measure('test',[t for t in times if t>=b]))
    else:fail.append('Cannot construct chronological splits')
    summary=json.loads((folder/'summary.json').read_text(encoding='utf-8'))
    if summary.get('data') not in ('synthetic_demo','local_unverified_csv'):
        raise ValueError('summary.json: unknown data provenance')
    if summary.get('opportunities')!=len(times) or summary.get('learning_rows')!=len(learning):
        raise ValueError('summary.json counts disagree with CSVs')
    return dict(data=summary['data'],ready=not fail,issues=fail,periods=result,
                settings=dict(max_missing=max_missing,min_labels=min_labels,
                              min_split_labels=min_split_labels))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('folder',help='Directory produced by replay.py')
    p.add_argument('--max-missing',type=float,default=.10)
    p.add_argument('--min-labels',type=int,default=150)
    p.add_argument('--min-split-labels',type=int,default=20)
    a=p.parse_args()
    if not (0<=a.max_missing<=1 and a.min_labels>=150 and a.min_split_labels>=20):
        p.error('Require max-missing in [0, 1], min-labels >= 150 and min-split-labels >= 20.')
    try: report=check(a.folder,a.max_missing,a.min_labels,a.min_split_labels)
    except (OSError,ValueError) as e:p.exit(2,f'Error: {e}\n')
    print(json.dumps(report,indent=2,allow_nan=False))
    p.exit(0 if report['ready'] else 3)

if __name__=='__main__':
    main()
