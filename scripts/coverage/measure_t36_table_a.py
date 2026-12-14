#!/usr/bin/env python3
"""T36 Table A: standard 1M single collection vs columnar 1M single collection.

Plan stated before the pass: 22 stage rows x 2 profiles; cold run + 3 warm runs
each. Expected wall time: under 3 minutes because every pipeline bounds its
result (limit/group/count/facet/bucket) or scans 1M with a compact result.
No fixture build or daemon rebuild happens here.
"""
from __future__ import annotations
import json, os, signal, socket, subprocess, sys, time, statistics
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'client'))
from nonodb import NonoDB
DAEMON=ROOT/'target/release/nonodb-daemon'
ROOTS={'standard':ROOT/'data/t36-standard-1m','columnar':ROOT/'data/t36-columnar-1m'}
OUT=ROOT/'data/coverage/t36-table-a.json'
WARM=3
CASES=[
 ('$match',[{'$match':{'status':'active'}},{'$count':'n'}]),
 ('$project',[{'$project':{'_id':1,'status':1}},{'$limit':1000}]),
 ('$addFields',[{'$addFields':{'x':{'$add':['$n',1]}}},{'$limit':1000}]),
 ('$set',[{'$set':{'x':{'$toUpper':['$status']}}},{'$limit':1000}]),
 ('$unset',[{'$unset':['blob']},{'$limit':1000}]),
 ('$group',[{'$group':{'_id':'$status','n':{'$sum':1},'total':{'$sum':'$amount'}}},{'$sort':{'_id':1}}]),
 ('$sort',[{'$sort':{'n':1,'_id':1}},{'$limit':100}]),
 ('$skip',[{'$sort':{'_id':1}},{'$skip':100},{'$limit':100}]),
 ('$limit',[{'$limit':100}]),
 ('$count',[{'$count':'n'}]),
 ('$facet',[{'$facet':{'by_status':[{'$group':{'_id':'$status','n':{'$sum':1}}}],'top':[{'$sort':{'n':-1}},{'$limit':5}]}}]),
 ('$bucket',[{'$bucket':{'groupBy':'$n','boundaries':[0,25,50,75,100],'default':'other','output':{'n':{'$sum':1}}}}]),
 ('$bucketAuto',[{'$bucketAuto':{'groupBy':'$n','buckets':4,'output':{'n':{'$sum':1}}}}]),
 ('$sortByCount',[{'$sortByCount':'$status'}]),
 ('$setWindowFields',[{'$setWindowFields':{'partitionBy':'$status','sortBy':{'_id':1},'output':{'row':{'$documentNumber':{}}}}},{'$limit':1000}]),
 ('$densify',[{'$match':{'n':{'$gte':0,'$lte':20}}},{'$sort':{'n':1}},{'$densify':{'field':'n','range':{'step':1,'bounds':[0,20]}}},{'$fill':{'output':{'status':{'value':'unknown'}}}},{'$limit':5000}]),
 ('$fill',[{'$match':{'n':{'$gte':0,'$lte':20}}},{'$sort':{'n':1}},{'$fill':{'output':{'status':{'value':'unknown'}}}},{'$limit':5000}]),
 ('$timeBucketGapfill',[{'$match':{'n':{'$gte':0,'$lt':6}}},{'$addFields':{'ts':{'$toDate':{'$add':[1700000000000,{'$multiply':['$n',60000]}]}}}},{'$timeBucketGapfill':{'field':'ts','unit':'minute','bounds':[{'$date':{'$numberLong':'1700000000000'}},{'$date':{'$numberLong':'1700000300000'}}],'output':{'n':{'method':'linear'}}}}]),
 ('$sample',[{'$limit':10000},{'$sample':{'size':5}}]),
 ('$unwind',[{'$limit':10000},{'$addFields':{'arr':[1,2]}},{'$unwind':'$arr'},{'$group':{'_id':'$arr','n':{'$sum':1}}}]),
 ('$replaceRoot',[{'$replaceRoot':{'newRoot':{'id':'$_id','status':'$status'}}},{'$limit':10000}]),
 ('$replaceWith',[{'$replaceWith':{'id':'$_id','status':'$status'}},{'$limit':10000}]),
]
BOUNDED={'$project':1000,'$addFields':1000,'$set':1000,'$unset':1000,'$limit':100,'$skip':100,'$sample':10000,'$unwind':10000,'$replaceRoot':10000,'$replaceWith':10000,'$setWindowFields':None}

def wait(sock,proc):
 for _ in range(4000):
  if sock.exists():
   s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
   try:s.connect(str(sock));s.close();return
   except OSError:s.close()
  if proc.poll() is not None:raise RuntimeError('daemon exited')
  time.sleep(.05)
 raise RuntimeError('socket timeout')

def run(profile):
 sock=ROOT/f'data/coverage-work/t36-{profile}.sock';sock.unlink(missing_ok=True)
 env=os.environ.copy();env.update({'NONODB_DATA':str(ROOTS[profile]),'NONODB_SOCK':str(sock),'NONODB_LOG':'warn','NONODB_CACHE_TTL':'0','NONODB_REQUEST_TIMEOUT':'120','NONODB_AGGREGATE_ALLOW_SCAN':'1'})
 log=open(ROOT/f'data/coverage-work/t36-{profile}.log','w')
 proc=subprocess.Popen([str(DAEMON)],env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
 try:
  wait(sock,proc);db=NonoDB(str(sock),cache_ttl=0,timeout=120);c=db.collection('docs');total=c.count({});rows={}
  for stage,pipeline in CASES:
   t=time.perf_counter();res=c.aggregate(pipeline);cold=(time.perf_counter()-t)*1000
   warm=[]
   for _ in range(WARM):
    t=time.perf_counter();c.aggregate(pipeline);warm.append(round((time.perf_counter()-t)*1000,3))
   examined=total
   if stage in ('$project','$addFields','$set','$unset'):examined=1000
   elif stage=='$limit':examined=100
   elif stage=='$skip':examined=total
   elif stage=='$sample':examined=10000
   elif stage=='$unwind':examined=10000
   elif stage in ('$replaceRoot','$replaceWith'):examined=10000
   elif stage in ('$densify','$fill'):examined=c.count({'n':{'$gte':0,'$lte':20}})
   elif stage=='$timeBucketGapfill':examined=c.count({'n':{'$gte':0,'$lt':6}})
   elif stage=='$match':examined=c.count({'status':'active'})
   rows[stage]={'cold_ms':round(cold,3),'warm_ms':warm,'warm_median_ms':round(statistics.median(warm),3),'documents_examined':examined,'result_rows':len(res),'request':pipeline,'result_sha256':__import__('hashlib').sha256(json.dumps(res,sort_keys=True).encode()).hexdigest()}
  db.close();return {'profile':profile,'collection_count':total,'rows':rows}
 finally:
  try:os.killpg(proc.pid,signal.SIGTERM)
  except ProcessLookupError:pass
  try:proc.wait(20)
  except subprocess.TimeoutExpired:proc.kill()
  log.close()

def main():
 stat=os.statvfs(ROOT);free=stat.f_bavail*stat.f_frsize/1e9
 if free<40:raise SystemExit(f'free below 40GB: {free:.1f}')
 out={'goal':'T36 Table A','fixture':'same 1,000,000 docs imported into single-collection standard and columnar stores','runs':{'cold':1,'warm':WARM},'profiles':{},'cases':[c[0] for c in CASES]}
 for profile in ('standard','columnar'):
  out['profiles'][profile]=run(profile)
  print(profile,'done',flush=True)
 OUT.write_text(json.dumps(out,indent=1)+'\n');print('wrote',OUT,flush=True)
if __name__=='__main__':main()
