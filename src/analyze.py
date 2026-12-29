import argparse,json,time,platform,hashlib
from pathlib import Path
from operator import add
from pyspark import SparkConf,SparkContext
from common import parse,item_pairs,rules_from_counts,recommend

def main():
    ap=argparse.ArgumentParser();ap.add_argument('input');ap.add_argument('output');args=ap.parse_args()
    started=time.perf_counter()
    sc=SparkContext(conf=SparkConf().setAppName('Lab5 Website Analytics'))
    sc.setLogLevel('WARN')
    lines=sc.textFile(args.input,minPartitions=4).cache()
    raw=lines.count();data=lines.map(parse).filter(lambda x:x is not None).cache();valid=data.count()
    if not valid: raise ValueError('no valid access records')
    def count_by(fn):
        return sorted(data.map(lambda d:(fn(d),1)).reduceByKey(add).collect())
    daily=[]
    for day,count in count_by(lambda d:d['date']):
        part=data.filter(lambda d:d['date']==day)
        daily.append({'date':day,'pv':count,'uv':part.map(lambda d:d['user_id']).distinct().count()})
    paths=sorted(count_by(lambda d:d['path']),key=lambda x:(-x[1],x[0]))
    # Train strictly on first five dates. Hold out the following two dates.
    days=sorted(x['date'] for x in daily);cutoff=days[min(4,len(days)-1)]
    train=data.filter(lambda d:d['date']<=cutoff and 200<=d['status']<400)
    baskets=train.map(lambda d:(d['user_id'],d['path'])).groupByKey().mapValues(lambda p:sorted(set(p))).cache()
    n=baskets.count()
    singles=dict(baskets.flatMap(lambda x:((p,1) for p in x[1])).reduceByKey(add).collect())
    pairs=dict(baskets.flatMap(lambda x:((p,1) for p in item_pairs(x[1]))).reduceByKey(add).collect())
    rules=rules_from_counts(singles,pairs,n)
    popular=sorted(singles,key=lambda p:(-singles[p],p))
    # Offline next-page task: first held-out visit is context, second distinct page is target.
    held=data.filter(lambda d:d['date']>cutoff and 200<=d['status']<400).map(lambda d:(d['user_id'],(d['timestamp'],d['path']))).groupByKey().collect()
    evaluations=[]
    for user,events in sorted(held):
        ordered=sorted(events); seen=[ordered[0][1]]
        target=next((p for _,p in ordered if p not in seen),None)
        if target is None: continue
        pred=recommend(rules,seen,popular);base=[p for p in popular if p not in seen][:3]
        evaluations.append({'user_id':user,'context':seen[0],'target':target,'recommendations':pred,'baseline':base,'hit':target in pred,'baseline_hit':target in base})
    out={'summary':{'raw':raw,'valid':valid,'invalid':raw-valid,'users':data.map(lambda d:d['user_id']).distinct().count(),'ips':data.map(lambda d:d['ip']).distinct().count(),'bytes':data.map(lambda d:d['bytes']).sum(),'success':data.filter(lambda d:200<=d['status']<400).count()},
        'daily':daily,'hourly':count_by(lambda d:d['hour']),'paths':paths,'browsers':count_by(lambda d:d['browser']),'os':count_by(lambda d:d['os']),'status':count_by(lambda d:d['status']),
        'rules':rules,'popular':popular,'training':{'cutoff':cutoff,'users':n,'singles':singles,'pairs':[[a,b,c] for (a,b),c in sorted(pairs.items())]},
        'evaluation':{'task':'first held-out page to next distinct page; HitRate@3','users':len(evaluations),'hits':sum(x['hit'] for x in evaluations),'baseline_hits':sum(x['baseline_hit'] for x in evaluations),'cases':evaluations},
        'runtime':{'master':sc.master,'application_id':sc.applicationId,'spark':sc.version,'python':platform.python_version(),'partitions':lines.getNumPartitions(),'seconds':time.perf_counter()-started}}
    Path(args.output).write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({'summary':out['summary'],'runtime':out['runtime']},ensure_ascii=False))
    baskets.unpersist();data.unpersist();lines.unpersist();sc.stop()
if __name__=='__main__':main()
