import os,sys,socket,subprocess,signal,time,json,statistics
from pathlib import Path
sys.path.insert(0,'client');from nonodb import NonoDB
r=Path.cwd();m=json.load(open('data/coverage/t35-accumulator-matrix.json'));g=m['build']['query']['group'];f=m['build']['query']['filter'];pipe=[{'$match':f},{'$group':g},{'$sort':{'_id':1}}]
roots={'1m':r/'data/comparable-1m','100m':r/'data/coverage-work/tier-a-100m'}
out={}
for size in ('1m','100m'):
 sock=r/f'data/coverage-work/t36fg-{size}.sock';sock.unlink(missing_ok=True)
 env=os.environ.copy();env.update({'NONODB_DATA':str(roots[size]),'NONODB_SOCK':str(sock),'NONODB_LOG':'warn','NONODB_CACHE_TTL':'0','NONODB_REQUEST_TIMEOUT':'300','NONODB_ALLOW_SUFFIX_SHARD_KEY':'1'})
 p=subprocess.Popen([str(r/'target/release/nonodb-daemon')],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
 try:
  for _ in range(4000):
   if sock.exists():
    s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    try:s.connect(str(sock));s.close();break
    except OSError:s.close()
   if p.poll() is not None:raise SystemExit('exit')
   time.sleep(.05)
  db=NonoDB(str(sock),cache_ttl=0,timeout=300);c=db.collection('docs');total=c.count({})
  t=time.perf_counter();res=c.aggregate(pipe);cold=round((time.perf_counter()-t)*1000,3);warm=[]
  for _ in range(3):
   t=time.perf_counter();c.aggregate(pipe);warm.append(round((time.perf_counter()-t)*1000,3))
  out[size]={'cold_ms':cold,'warm_ms':warm,'warm_median_ms':round(statistics.median(warm),3),'documents_examined':sum(x.get('count',0) for x in res),'fixture_documents':total,'result_rows':len(res),'request':pipe,'sidecar':True}
  print(size,total,cold,warm,len(res),out[size]['documents_examined'],flush=True)
 finally:
  try:os.killpg(p.pid,signal.SIGTERM)
  except ProcessLookupError:pass
  try:p.wait(15)
  except Exception:p.kill()
json.dump(out,open('data/coverage-work/t36-filtered-group.json','w'),indent=1)
