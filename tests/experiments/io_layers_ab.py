#!/usr/bin/env python3
"""Serial, interleaved paired trials. Variants JSON supplies frozen binary paths.

A legacy=true variant is the saved CRC-era complete benchmark and its matching
client library, never a compatibility mode. Extra args apply to modern binaries.
"""
import argparse,csv,hashlib,io,json,os,platform,re,subprocess
from pathlib import Path
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--variants',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
p.add_argument('--trials',type=int,default=5);p.add_argument('--iterations',type=int,default=128)
p.add_argument('--mode',default='shared',choices=['shared','chunks']);p.add_argument('--bytes',type=int,default=65536)
a=p.parse_args();variants=json.loads(a.variants.read_text())
if a.trials<1 or a.iterations<1 or not variants:p.error('positive trials/iterations and nonempty variants required')
for v in variants:
 cache=Path(v['binary']).parent/'CMakeCache.txt'
 if cache.exists():
  config=cache.read_text()
  if 'CMAKE_BUILD_TYPE:STRING=Release' not in config or any(key+':BOOL=ON' in config for key in ['KYTE_ENABLE_FAULT_INJECTION','KYTE_ENABLE_COVERAGE']):
   p.error('benchmarks require Release, fault injection and coverage OFF')
a.output.mkdir(parents=True,exist_ok=False)
manifest={'kernel':platform.platform(),'affinity':sorted(os.sched_getaffinity(0)),'variants':variants,'commands':[],
 'git_head':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),'sha256':{},
 'device':'SPDK malloc, not physical NVMe','warmup_rounds':1,'trials':a.trials,
 'verification':'every read payload and automatic offsets; Busy-only retries','working_tree':'uncommitted'}
for v in variants:
 for key in ['binary','client']:
  path=Path(v[key]);manifest['sha256'][str(path)]=hashlib.sha256(path.read_bytes()).hexdigest()
rows=[]
try:
 for trial in range(a.trials+1):
  order=variants[trial%len(variants):]+variants[:trial%len(variants)]
  for v in order:
   label=f'{trial}-{v["name"]}'
   cmd=[v['binary']]
   if v.get('legacy'):
    if a.iterations!=32 or a.bytes!=65536:raise ValueError('saved historical fixture requires 32 x 32 x 64KiB')
    cmd += [a.mode,'2','64','32',str(a.bytes)]
   else:
    cmd += ['--backend','spdk-malloc','--mode',a.mode,'--channels','2','--batch','64','--threads','32',
      '--bytes',str(a.bytes),'--iterations',str(a.iterations),'--metrics-output',str((a.output/(label+'-stages.csv')).resolve())]
    cmd += v.get('args',[])
   env=os.environ.copy();env['LD_LIBRARY_PATH']=str(Path(v['client']).parent)+':'+env.get('LD_LIBRARY_PATH','')
   manifest['commands'].append(cmd)
   r=subprocess.run(cmd,env=env,capture_output=True,text=True,timeout=180)
   (a.output/(label+'.log')).write_text(r.stdout+r.stderr)
   if r.returncode:raise RuntimeError(f'{label} exit {r.returncode}')
   lines=[s for s in re.sub(r'\x1b\[[0-9;]*m','',r.stdout).splitlines() if s.startswith(('backend,','spdk-malloc,','mode,',a.mode+','))]
   data=list(csv.DictReader(io.StringIO('\n'.join(lines))))
   if len(data)!=2:raise RuntimeError(f'{label}: expected append and read')
   if trial:
    for row in data:rows.append(dict(trial=trial,variant=v['name'],**row))
  print(f'completed round {trial}',flush=True)
 keys=list(dict.fromkeys(k for row in rows for k in row))
 with (a.output/'results.csv').open('w') as f:
  w=csv.DictWriter(f,fieldnames=keys);w.writeheader();w.writerows(rows)
 manifest['status']='passed'
finally:
 (a.output/'provenance.json').write_text(json.dumps(manifest,indent=2)+'\n')
