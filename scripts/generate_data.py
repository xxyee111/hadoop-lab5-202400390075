"""Deterministic synthetic access logs; no real users or production traffic."""
import json, random
from datetime import datetime, timedelta, timezone
from pathlib import Path

root = Path(__file__).resolve().parents[1]
rng = random.Random(20261229)
groups = [['/courses','/courses/spark','/docs/spark'], ['/shop','/shop/books','/cart'], ['/news','/news/data','/about']]
rows = []
for user in range(1, 601):
    pages = groups[user % 3]
    browser, os = rng.choice([('Chrome','Windows'), ('Firefox','Linux'), ('Safari','macOS'), ('Chrome','Android')])
    for day in range(7):
        for session in range(rng.randint(1, 3)):
            hour = rng.choices(range(24), weights=[1]*8+[3]*10+[8]*5+[2])[0]
            start = datetime(2026,12,20+day,hour,rng.randrange(60),tzinfo=timezone(timedelta(hours=8)))
            visits = [pages[0], pages[1], pages[2]]
            if rng.random() < .3: visits.append(rng.choice(['/search','/help','/about']))
            for step, page in enumerate(visits):
                status = rng.choices([200,304,404,500], [90,5,4,1])[0]
                rows.append({'ip':f'10.20.{user//256}.{user%256}', 'user_id':f'u{user:04d}',
                    'timestamp':(start+timedelta(seconds=step*60)).isoformat(), 'method':'GET',
                    'path':page, 'status':status, 'bytes':rng.randint(300,18000) if status != 304 else 0,
                    'browser':browser, 'os':os})
rng.shuffle(rows)
out=root/'data/access.jsonl'; out.parent.mkdir(exist_ok=True)
# Keep the original experiment's CRLF bytes identical on Windows and Linux.
out.write_text('\n'.join(json.dumps(x,ensure_ascii=False) for x in rows)+'\n{broken json}\n'+json.dumps({'ip':'bad'})+'\n',encoding='utf-8',newline='\r\n')
(root/'data/description.json').write_text(json.dumps({'synthetic':True,'seed':20261229,'valid_rows':len(rows),'invalid_rows':2,'users':600,'days':7},indent=2),encoding='utf-8',newline='\n')
print(len(rows))
