#!/usr/bin/env python3
"""T38 1M sharded search measurement on a copy.
Plan stated before the pass: 3 operations x cold + 3 warm, plus 2 index builds.
Expected under 10 minutes. No 100M run: the 100M root has no explicit text index.
"""
import json,os,socket,subprocess,signal,time,statistics,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2];sys.path.insert(0,str(ROOT/'client'))
from nonodb import NonoDB
DAEMON=ROOT/'target/release/nonodb-daemon';DATA=ROOT/'data/contract-gap/t38-search-1m';SOCK=ROOT/'data/coverage-work/t38-search.sock';OUT=ROOT/'data/coverage/t38-search-measurements.json'
def wait(sock,p):
 for _ in range(6000):
  if sock.exists():
   s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
   try:s.connect(str(sock));s.close();return
   except OSError:s.close()
  if p.poll() is not None:raise RuntimeError('daemon exited')
  time.sleep(.05)
 raise RuntimeError('socket timeout')
def timed(fn):
 t=time.perf_counter();v=fn();return v,round((time.perf_counter()-t)*1000,3)
def main():
 if os.statvfs(DATA).f_bavail*os.statvfs(DATA).f_frsize/1e9<40:raise SystemExit('disk below 40 GB')
 SOCK.unlink(missing_ok=True)
 env=os.environ.copy();env.update({'NONODB_DATA':str(DATA),'NONODB_SOCK':str(SOCK),'NONODB_LOG':'warn','NONODB_CACHE_TTL':'0','NONODB_REQUEST_TIMEOUT':'1800','NONODB_AGGREGATE_ALLOW_SCAN':'1'})
 log=open(ROOT/'data/coverage-work/t38-search.log','w');p=subprocess.Popen([str(DAEMON)],env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
 try:
  wait(SOCK,p);db=NonoDB(str(SOCK),cache_ttl=0,timeout=1800);c=db.collection('docs');n=c.count({})
  builds={}
  for kind,fn,existing in [('text',lambda:c.create_text_index('name'),'name' in c.list_text_indexes()),('fuzzy',lambda:c.create_fuzzy_index('name'),'name' in c.list_fuzzy_indexes())]:
   if existing:
    builds[kind]={'build_ms':0,'reused':True}
    continue
   try:
    _,ms=timed(fn);builds[kind]={'build_ms':ms,'reused':False}
   except Exception as e:builds[kind]={'error':str(e)}
  rows={}
  for op,fn in [('search',lambda:c.search('name','user',limit=10)),('fuzzy',lambda:c.fuzzy('name','user',max_distance=2,limit=10)),('search_all',lambda:c.search_all(query='user',fields=['name'],limit=10))]:
   try:
    v,cold=timed(fn);warm=[]
    for _ in range(3):
     _,ms=timed(fn);warm.append(ms)
    rows[op]={'cold_ms':cold,'warm_ms':warm,'warm_median_ms':round(statistics.median(warm),3),'documents_examined':n,'result_rows':len(v) if isinstance(v,list) else len(v.get('results',[]))}
   except Exception as e:rows[op]={'error':str(e),'documents_examined':n}
  out={'goal':'T38 search measurement','fixture':'data/contract-gap/t38-search-1m copy of comparable-1m','documents':n,'plan':{'operations':3,'index_builds':2,'cold':1,'warm':3},'builds':builds,'rows':rows,'100m':{'status':'NOT RUN','reason':'data/shard-perf-write has no explicit text index; BM25 without an index is not measured'}}
  OUT.write_text(json.dumps(out,indent=1)+'\n');print(json.dumps({'documents':n,'builds':builds,'rows':rows},indent=1))
 finally:
  try:os.killpg(p.pid,signal.SIGTERM)
  except ProcessLookupError:pass
  try:p.wait(20)
  except subprocess.TimeoutExpired:p.kill()
  log.close()
if __name__=='__main__':main()
