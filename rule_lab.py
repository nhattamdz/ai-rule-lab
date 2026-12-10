"""Offline rule discovery. No market, wallet, API, or order integration."""
import argparse, csv, json, math, random
from pathlib import Path
from statistics import mean

def demo():
    rng=random.Random(25)
    for i in range(600):
        liquidity, spread, movement = (rng.random() for _ in range(3))
        p=.64 if liquidity>.57 and spread<.55 else .37
        pnl=(.85 if rng.random()<p else -1.0)-.025
        yield i*120, i*120+60, (liquidity, spread, movement), pnl

def read(path, features):
    if (not 1<=len(features)<=12 or len(set(features))!=len(features)
        or any(not f.startswith('x_') for f in features)):
        raise ValueError('Choose 1 to 12 distinct predictor columns named x_...')
    with open(path, encoding='utf-8-sig',newline='') as f:
        r=csv.DictReader(f)
        if not set(['decision_s','known_s','net_pnl',*features]) <= set(r.fieldnames or ()):
            raise ValueError('Missing required columns.')
        for row in r:
            yield (int(row['decision_s']),int(row['known_s']),
                   tuple(float(row[k]) for k in features),float(row['net_pnl']))

def parts(rows):
    rows=sorted(rows)
    if len(rows)<150 or len({r[0] for r in rows})!=len(rows):
        raise ValueError('Need at least 150 rows and one opportunity per decision timestamp.')
    if any(t>=k or not all(math.isfinite(z) for z in (*x,y)) for t,k,x,y in rows):
        raise ValueError('Invalid time or non-finite value.')
    i,j=len(rows)*6//10,len(rows)*8//10
    a,b=rows[i][0],rows[j][0]
    train=[r for r in rows[:i] if r[1]<a]
    valid=[r for r in rows[i:j] if r[1]<b]
    test=rows[j:]
    if min(len(train),len(valid),len(test))<20:
        raise ValueError('Not enough independent samples after removing overlapping labels.')
    return train,valid,test,len(rows)-len(train)-len(valid)-len(test)

def tree(rows, depth, leaf=20):
    base=mean(r[3] for r in rows)
    if depth==0 or len(rows)<2*leaf:return {'mean':base}
    best=0; split=None
    for i in range(len(rows[0][2])):
        vs=sorted(r[2][i] for r in rows)
        for p in range(1,10):
            k=vs[len(vs)*p//10]
            l=[r for r in rows if r[2][i]<=k]
            q=[r for r in rows if r[2][i]>k]
            if min(len(l),len(q))<leaf:continue
            score=len(l)*len(q)/len(rows)*(mean(r[3] for r in l)-mean(r[3] for r in q))**2
            if score>best:best,split=score,(i,k,l,q)
    if split is None:return {'mean':base}
    i,k,l,q=split
    return {'i':i,'threshold':k,'left':tree(l,depth-1,leaf),'right':tree(q,depth-1,leaf)}

def predict(t,x):
    while 'i' in t:t=t['left'] if x[t['i']]<=t['threshold'] else t['right']
    return t['mean']

def summarize(rows):
    p=peak=dd=0.
    for r in rows:
        p+=r[3];peak=max(p,peak);dd=max(dd,peak-p)
    return {'signals':len(rows),'net_pnl':round(p,6),'max_drawdown':round(dd,6)}

def select(rows,t,gate):
    return [r for r in rows if predict(t,r[2])>gate]

def describe(t, features, gate, path=()):
    if 'mean' in t:
        return [{'if_all':list(path),'action':'simulate' if t['mean']>gate else 'skip',
                 'train_avg_net':round(t['mean'],6)}]
    i,k=t['i'],t['threshold']
    return describe(t['left'],features,gate,(*path,[features[i],'<=',k]))+describe(
        t['right'],features,gate,(*path,[features[i],'>',k]))

def run(rows, features):
    train,valid,test,purged=parts(rows)
    base_v=summarize(valid)
    chosen=None
    for depth in (1,2,3):
        t=tree(train,depth)
        for gate in (0,.02,.05):
            s=summarize(select(valid,t,gate))
            if (s['signals']>=10 and s['net_pnl']>max(0,base_v['net_pnl'])
                and s['max_drawdown']<=base_v['max_drawdown']):
                score=(s['net_pnl'],-depth,-gate)
                if chosen is None or score>chosen[0]:chosen=score,t,gate,s
    base_test=summarize(test)
    report={'train_rows':len(train),'validation_rows':len(valid),'test_rows':len(test),
            'purged_overlap_rows':purged,'baseline_all_test':base_test,
            'baseline_never_test':summarize([]),'candidate_rules':[]}
    if chosen is None:return dict(report,result='no_candidate_on_validation')
    _,t,gate,validation=chosen
    measured=summarize(select(test,t,gate))
    passed=(measured['signals']>=10 and measured['net_pnl']>max(0,base_test['net_pnl'])
            and measured['max_drawdown']<=base_test['max_drawdown'])
    return dict(report,result='passed_offline_gate' if passed else 'failed_holdout',
                candidate_rules=describe(t,features,gate),validation_candidate=validation,
                candidate_test=measured)

def main():
    p=argparse.ArgumentParser()
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--demo',action='store_true');g.add_argument('--csv')
    p.add_argument('--features',default='x_liquidity,x_spread,x_movement')
    p.add_argument('--out',default='bao_cao.json')
    p.add_argument('--synthetic-csv',action='store_true',help='Mark CSV as synthetic data')
    a=p.parse_args()
    fs=('x_liquidity','x_spread','x_movement') if a.demo else tuple(a.features.split(','))
    try: result=run(list(demo() if a.demo else read(a.csv,fs)),fs)
    except (ValueError, TypeError, OSError) as exc:p.exit(2,f'Error: {exc}\n')
    result['data']='synthetic_demo' if a.demo or a.synthetic_csv else 'user_supplied_unverified'
    result['live_enabled']=False
    report=json.dumps(result,indent=2,ensure_ascii=False,allow_nan=False)
    Path(a.out).write_text(report+'\n',encoding='utf-8')
    print(report)

if __name__=='__main__':main()
