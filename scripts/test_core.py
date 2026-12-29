import sys,json
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from common import parse,recommend,rules_from_counts,item_pairs
base={'ip':'10.0.0.1','user_id':'u1','timestamp':'2026-12-20T20:00:00+00:00','method':'GET','path':'/a','status':200,'bytes':1,'browser':'Chrome','os':'Linux'}
assert parse(json.dumps(base))['date']=='2026-12-21'
assert parse(json.dumps(base))['hour']==4
for k,v in [('ip','bad'),('timestamp','bad'),('timestamp','2026-12-20'),('status',99),('status',True),('bytes',-1),('path','abc'),('user_id','')]:
    assert parse(json.dumps(dict(base,**{k:v}))) is None,(k,v)
for value in ['bad','null','[]','{}']:assert parse(value) is None
assert list(item_pairs(['a','a','b']))==[('a','b')]
rules=rules_from_counts({'a':40,'b':30},{('a','b'):25},100)
assert len(rules)==2 and rules[0]['lift']>1
assert recommend(rules,['a'],['a','b','c'])==['b','c']
assert recommend([],['a'],['a','b','c'])==['b','c']
assert recommend(rules,[],['a','b','c'])==['a','b','c']
assert rules_from_counts({'a':40,'b':30},{('a','b'):19},100)==[]
print(json.dumps({'passed':True,'checks':20,'coverage':['timezone','malformed input','bounds','duplicates','rules','exclusion','fallback','minimum count']}))
