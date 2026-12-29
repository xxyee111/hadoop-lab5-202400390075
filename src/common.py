import json, ipaddress
from datetime import datetime
from itertools import combinations

def parse(line):
    try:
        d=json.loads(line)
        ipaddress.ip_address(d['ip'])
        ts=datetime.fromisoformat(d['timestamp'])
        if ts.utcoffset() is None: return None
        if not all(isinstance(d[k],str) and d[k] for k in ['user_id','method','path','browser','os']): return None
        if not d['path'].startswith('/') or type(d['status']) is not int or not 100<=d['status']<=599: return None
        if type(d['bytes']) is not int or d['bytes']<0: return None
        # Normalize every input time to UTC+08:00 before grouping.
        from datetime import timezone,timedelta
        ts=ts.astimezone(timezone(timedelta(hours=8)))
        d['date']=ts.date().isoformat();d['hour']=ts.hour
        return d
    except (ValueError,KeyError,TypeError,AttributeError): return None

def item_pairs(pages):
    return combinations(sorted(set(pages)),2)

def rules_from_counts(singles,pairs,n,min_count=20):
    rules=[]
    for (a,b),count in pairs.items():
        if count<min_count: continue
        for source,target in [(a,b),(b,a)]:
            confidence=count/singles[source]
            lift=confidence/(singles[target]/n)
            if confidence>=.2 and lift>1:
                rules.append({'source':source,'target':target,'count':count,'support':count/n,'confidence':confidence,'lift':lift})
    return sorted(rules,key=lambda r:(r['source'],-r['lift'],-r['confidence'],r['target']))

def recommend(rules,seen,popular,k=3):
    seen=set(seen);scores={}
    for r in rules:
        if r['source'] in seen and r['target'] not in seen:
            score=r['confidence']*r['lift']
            scores[r['target']]=max(scores.get(r['target'],0),score)
    ranked=sorted(scores,key=lambda p:(-scores[p],p))
    for p in popular:
        if p not in seen and p not in ranked: ranked.append(p)
    return ranked[:k]
