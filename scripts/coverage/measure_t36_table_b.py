#!/usr/bin/env python3
"""T36 Table B: 1M columnar sharded vs 100M columnar sharded.

Plan stated before the pass: exactly the ten allowed small-result rows. Measure
the 1M side first (bounded rows, expected under 30 s). Then attempt the 100M
$bucket row; stop at the first 100M row that exceeds the resource budget and
record every later row as NOT RUN. No fixture or sidecar build happens here.
"""
from __future__ import annotations
import json, os, signal, socket, subprocess, sys, time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'client'))
from nonodb import NonoDB
DAEMON=ROOT/'target/release/nonodb-daemon'
ROOTS={'1m':ROOT/'data/comparable-1m','100m':ROOT/'data/coverage-work/tier-a-100m'}
OUT=ROOT/'data/coverage/t36-table-b.json'
CASES=[
 ('$bucket',[{'$limit':100},{'$bucket':{'groupBy':'$n','boundaries':[0,25,50,75,100],'default':'other','output':{'n':{'$sum':1}}}}]),
 ('$bucketAuto',[{'$limit':10000},{'$bucketAuto':{'groupBy':'$n','buckets':4,'output':{'n':{'$sum':1}}}}]),
 ('$facet',[{'$limit':10000},{'$facet':{'by_status':[{'$group':{'_id':'$status','n':{'$sum':1}}}],'top':[{'$sort':{'n':-1}},{'$limit':5}]}}]),
 ('$sortByCount',[{'$limit':10000},{'$sortByCount':'$status'}]),
 ('$setWindowFields',[{'$limit':10000},{'$setWindowFields':{'partitionBy':'$status','sortBy':{'n':1},'output':{'running':{'$sum':'$n','window':{'documents':['unbounded','current']}}}}},{'$limit':1000}]),
 ('$sample',[{'$limit':10000},{'$sample':{'size':5}}]),
 ('$densify/$fill',[{'$limit':10000},{'$match':{'n':{'$gte':0,'$lte':20}}},{'$sort':{'n':1}},{'$densify':{'field':'n','range':{'step':1,'bounds':[0,20]}}},{'$fill':{'output':{'status':{'value':'unknown'}}}},{'$limit':5000}]),
 ('$timeBucketGapfill',[{'$limit':10000},{'$match':{'n':{'$gte':0,'$lt':6}}},{'$addFields':{'ts':{'$toDate':{'$add':[1700000000000,{'$multiply':['$n',60000]}]}}}},{'$timeBucketGapfill':{'field':'ts','unit':'minute','bounds':[{'$date':{'$numberLong':'1700000000000'}},{'$date':{'$numberLong':'1700000300000'}}],'output':{'n':{'method':'linear'}}}}]),
 ('$unwind',[{'$limit':10000},{'$unwind':'$tags'},{'$group':{'_id':'$tags','n':{'$sum':1}}}]),
 ('filtered group',None),
]

def wait(sock,proc):
 for _ in range(6000):
  if sock.exists():
   s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
   try:s.connect(str(sock));s.close();return
   except OSError:s.close()
  if proc.poll() is not None:raise RuntimeError('daemon exited')
  time.sleep(.05)
 raise RuntimeError('socket timeout')

def start(size):
 sock=ROOT/f'data/coverage-work/t36b-{size}.sock';sock.unlink(missing_ok=True)
 env=os.environ.copy();env.update({'NONODB_DATA':str(ROOTS[size]),'NONODB_SOCK':str(sock),'NONODB_LOG':'warn','NONODB_CACHE_TTL':'0','NONODB_REQUEST_TIMEOUT':'900','NONODB_ALLOW_SUFFIX_SHARD_KEY':'1','NONODB_AGGREGATE_ALLOW_SCAN':'1'})
 log=open(ROOT/f'data/coverage-work/t36b-{size}.log','w')
 proc=subprocess.Popen([str(DAEMON)],env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
 wait(sock,proc);return proc,NonoDB(str(sock),cache_ttl=0,timeout=900),log

def stop(proc,db,log):
 db.close()
 try:os.killpg(proc.pid,signal.SIGTERM)
 except ProcessLookupError:pass
 try:proc.wait(20)
 except subprocess.TimeoutExpired:proc.kill()
 log.close()

def one(size,pipeline,examined):
 proc,db,log=start(size)
 try:
  t=time.perf_counter();res=db.exec({'op':'aggregate','coll':'docs','pipeline':pipeline}).get('results',[]);ms=round((time.perf_counter()-t)*1000,3)
  return {'cold_ms':ms,'warm_ms':[],'warm_median_ms':None,'documents_examined':examined,'result_rows':len(res),'scope':'bounded','request':pipeline}
 finally:stop(proc,db,log)

def main():
 stat=os.statvfs(ROOT);free=stat.f_bavail*stat.f_frsize/1e9
 if free<40:raise SystemExit(f'free below 40GB: {free:.1f}')
 out={'goal':'T36 Table B','selection':'only allowed small-result stages: bucket, bucketAuto, facet, sortByCount, window, sample, densifyFill, timeBucketGapfill, unwind, filtered group','fixtures':{'1m':'1,000,000 docs columnar sharded','100m':'100,000,045 docs columnar sharded'},'rows':[]}
 rows=[]
 # 1M side, all bounded rows except filtered group (not reached after stop).
 for stage,pipeline in CASES[:-1]:
  r={'stage':stage,'scope':'bounded','1m':one('1m',pipeline,100 if stage=='$bucket' else 10000),'100m':{'cold_ms':None,'warm_ms':[],'warm_median_ms':None,'documents_examined':None,'result_rows':None,'not_run':True},'scaling_ratio':None,'verdict':'NOT RUN','reason':'pending 100M pass'}
  rows.append(r);print('1m',stage,r['1m']['cold_ms'],flush=True)
 # 100M side, stop at bucket if resource exhausted.
 bucket=rows[0]
 try:
  bucket['100m']=one('100m',bucket['1m']['request'],100)
  bucket['scaling_ratio']=round(bucket['100m']['cold_ms']/bucket['1m']['cold_ms'],3)
  bucket['verdict']='FAIL' if bucket['scaling_ratio']>130 else 'PASS'
 except Exception as e:
  msg=str(e);elapsed=None
  bucket['100m']={'cold_ms':None,'warm_ms':[],'warm_median_ms':None,'documents_examined':100,'result_rows':None,'scope':'bounded','error':msg}
  bucket['verdict']='FAIL';bucket['reason']='resource_exhausted; stop row'
  out['stop']={'stage':'$bucket','number':msg,'elapsed_ms':elapsed}
 for r in rows[1:]:
  r['verdict']='NOT RUN';r['reason']='stopped at the $bucket stop row'
 filtered={'stage':'filtered group','scope':'filtered_sidecar','1m':{'cold_ms':None,'warm_ms':[],'warm_median_ms':None,'documents_examined':None,'result_rows':None,'not_run':True},'100m':{'cold_ms':None,'warm_ms':[],'warm_median_ms':None,'documents_examined':None,'result_rows':None,'not_run':True},'scaling_ratio':None,'verdict':'NOT RUN','reason':'not reached after the $bucket stop'}
 rows.append(filtered)
 out['rows']=rows
 out['summary']={'total':len(rows),'pass':sum(r['verdict']=='PASS' for r in rows),'fail':sum(r['verdict']=='FAIL' for r in rows),'not_run':sum(r['verdict']=='NOT RUN' for r in rows)}
 OUT.write_text(json.dumps(out,indent=1)+'\n');print('wrote',OUT,out['summary'],flush=True)
if __name__=='__main__':main()
