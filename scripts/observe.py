"""Снимки HPA, Deployment и текущих ресурсов из Metrics API, время UTC."""
import argparse,csv,datetime,json,subprocess,time

p=argparse.ArgumentParser()
p.add_argument('--seconds',type=int,default=540)
p.add_argument('--interval',type=int,default=5)
a=p.parse_args()
def get(*args):
    out=subprocess.check_output(['kubectl','--context','flowlab','-n','flow','get',*args,'-o','json'])
    return json.loads(out)
out=csv.writer(__import__('sys').stdout)
out.writerow(['utc','ready','desired','cpu_percent','target_percent'])
end=time.monotonic()+a.seconds
while time.monotonic()<end:
    h=get('hpa','flow')['status']
    dep=get('deployment','flow')['status']
    metrics=h.get('currentMetrics',[])
    utilization=next((m['resource']['current'].get('averageUtilization','') for m in metrics if m.get('type')=='Resource'),'')
    out.writerow([datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'),dep.get('readyReplicas',0),h.get('desiredReplicas',0),utilization,70])
    __import__('sys').stdout.flush()
    time.sleep(a.interval)
