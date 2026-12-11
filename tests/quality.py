"""Проверка работающего HTTP API, сравнение с независимым расчётом."""
import argparse, csv, http.client, json, math, random, statistics
from collections import deque, Counter
from datetime import datetime, timezone

p = argparse.ArgumentParser()
p.add_argument('--port', type=int, default=18080)
p.add_argument('--output', default='evidence/quality.csv')
args = p.parse_args()
conn = http.client.HTTPConnection('127.0.0.1', args.port, timeout=5)
def request(method, path, body=None, expected=200):
    conn.request(method, path, body, {'Host':'flow.test','Content-Type':'application/json'})
    r = conn.getresponse()
    content = r.read()
    assert r.status == expected, (r.status, content)
    return json.loads(content) if expected == 200 else None

rng = random.Random(731)
hist = deque(maxlen=50)
conf = Counter()
errors = []
with open(args.output,'w',newline='') as f:
    writer = csv.writer(f)
    writer.writerow(['index','observed_rps','forecast_rps','injected','detected'])
    for i in range(2050):
        spike = i >= 50 and (i-50) % 79 == 0
        value = round(1000 + 20*math.sin(i/90) + rng.gauss(0,20) + (240 if spike else 0), 3)
        body = json.dumps(dict(timestamp=datetime.now(timezone.utc).isoformat(),cpu=42,rps=value))
        result = request('POST','/metrics?stream=63',body)
        if len(hist)==50:
            mean = statistics.mean(hist)
            assert abs(result['forecast_rps']-mean)<1e-7
            assert result['anomaly']==(abs(value-mean)>2*statistics.pstdev(hist))
            conf['TP' if spike and result['anomaly'] else 'FN' if spike else 'FP' if result['anomaly'] else 'TN'] += 1
            errors.append(abs(mean-value)/value)
            writer.writerow([i,value,round(mean,6),int(spike),int(result['anomaly'])])
        hist.append(value)
    latest=request('GET','/analyze?stream=63')
    assert latest==request('GET','/analyze?stream=63&cache=off')
    assert abs(latest['forecast_rps']-statistics.mean(hist))<1e-7
    request('POST','/metrics?stream=63','{"cpu":33}',400)
    request('GET','/analyze?stream=64',expected=400)
print(json.dumps(dict(seed=731,warmup=50,n=len(errors),TP=conf['TP'],FN=conf['FN'],FP=conf['FP'],TN=conf['TN'],
 forecast_within_10pct=sum(e<=.1 for e in errors)/len(errors),mape=statistics.mean(errors),
 fpr=conf['FP']/(conf['FP']+conf['TN']),recall=conf['TP']/(conf['TP']+conf['FN']),independent_window_checks=len(errors)),indent=2))
