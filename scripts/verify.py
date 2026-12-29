"""Independent standard-library oracle for all Spark aggregates and mining counts."""
import json,sys,hashlib
from pathlib import Path
from collections import Counter,defaultdict
from itertools import combinations
from datetime import datetime,timezone,timedelta
root=Path(__file__).resolve().parents[1]
d=json.loads((root/'results/analysis.json').read_text(encoding='utf-8'))
rows=[];bad=0
for line in (root/'data/access.jsonl').read_text(encoding='utf-8').splitlines():
    try:
        x=json.loads(line);ts=datetime.fromisoformat(x['timestamp']).astimezone(timezone(timedelta(hours=8)))
        for k in ['ip','user_id','method','path','status','bytes','browser','os']: assert k in x
        x['date']=ts.date().isoformat();x['hour']=ts.hour;rows.append(x)
    except (ValueError,KeyError,AssertionError):bad+=1
assert d['summary']=={'raw':len(rows)+bad,'valid':len(rows),'invalid':bad,'users':len({x['user_id'] for x in rows}),'ips':len({x['ip'] for x in rows}),'bytes':sum(x['bytes'] for x in rows),'success':sum(200<=x['status']<400 for x in rows)}
for name,key in [('hourly','hour'),('paths','path'),('browsers','browser'),('os','os'),('status','status')]:
    assert dict(d[name])==dict(Counter(x[key] for x in rows)),name
for day in d['daily']:
    subset=[x for x in rows if x['date']==day['date']]
    assert day['pv']==len(subset) and day['uv']==len({x['user_id'] for x in subset})
baskets=defaultdict(set)
for x in rows:
    if x['date']<=d['training']['cutoff'] and 200<=x['status']<400:baskets[x['user_id']].add(x['path'])
single=Counter();pair=Counter()
for pages in baskets.values():single.update(pages);pair.update(combinations(sorted(pages),2))
assert dict(single)==d['training']['singles']
assert pair=={(a,b):c for a,b,c in d['training']['pairs']}
expected={}
for (a,b),count in pair.items():
    for source,target in [(a,b),(b,a)]:
        conf=count/single[source];lift=conf/(single[target]/len(baskets))
        if count>=20 and conf>=.2 and lift>1:expected[(source,target)]=(count,conf,lift)
assert len(expected)==len(d['rules'])
for r in d['rules']:
    c,conf,lift=expected[(r['source'],r['target'])]
    assert r['count']==c and abs(r['confidence']-conf)<1e-12 and abs(r['lift']-lift)<1e-12
events=defaultdict(list)
for x in rows:
    if x['date']>d['training']['cutoff'] and 200<=x['status']<400:events[x['user_id']].append((x['timestamp'],x['path']))
checked=0
for case in d['evaluation']['cases']:
    seq=sorted(events[case['user_id']]);context=seq[0][1];target=next(p for _,p in seq if p!=context)
    assert case['context']==context and case['target']==target
    scores={b:conf*lift for (a,b),(_,conf,lift) in expected.items() if a==context and b!=context}
    ranking=sorted(scores,key=lambda p:(-scores[p],p))
    for p in d['popular']:
        if p!=context and p not in ranking:ranking.append(p)
    assert case['recommendations']==ranking[:3]
    assert case['baseline']==[p for p in d['popular'] if p!=context][:3]
    assert case['hit']==(target in ranking[:3])
    assert case['baseline_hit']==(target in case['baseline'])
    checked+=1
assert checked==d['evaluation']['users']
assert sum(x['hit'] for x in d['evaluation']['cases'])==d['evaluation']['hits']
assert sum(x['baseline_hit'] for x in d['evaluation']['cases'])==d['evaluation']['baseline_hits']
assert d['runtime']['master']=='yarn' and d['runtime']['partitions']>=4
digest=hashlib.sha256((root/'data/access.jsonl').read_bytes()).hexdigest()
assert digest==(root/'results/hdfs-input-sha256.txt').read_text().split()[0]
assert 'SUCCEEDED' in (root/'results/yarn-status.txt').read_text()
result={'passed':True,'aggregate_groups':7,'rules_checked':len(expected),'evaluation_cases':checked,'input_sha256':digest,'master':d['runtime']['master']}
(root/'results/verification.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
print(json.dumps(result))
