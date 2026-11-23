import csv,hashlib,io,json,os,platform,re,subprocess
from pathlib import Path
out=Path('/tmp/kyte-metadata-measure-split-final');out.mkdir(exist_ok=False)
new=Path('/tmp/kytestore-scale-hardening-release');old=Path('/tmp/kyte-metadata-baseline')
manifest={'kernel':platform.platform(),'affinity':sorted(os.sched_getaffinity(0)), 'head':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(), 'working_tree':'uncommitted','commands':[],'sha256':{},'status':'running','metadata_cache':'load immediately after writer, filesystem page cache not dropped','metadata_scope':'directory/checkpoint only, not physical chunks','trials':3,'warmups':1}
for binary in [new/'metadata_bench',new/'kyte_localkv_bench',old/'kyte_localkv_bench']:
 manifest['sha256'][str(binary)]=hashlib.sha256(binary.read_bytes()).hexdigest()
rows=[]
def run(label,args,prefixes):
 manifest['commands'].append(args)
 r=subprocess.run(args,text=True,capture_output=True,timeout=180)
 (out/(label+'.log')).write_text(r.stdout+r.stderr)
 if r.returncode:raise RuntimeError(label+': '+str(r.returncode))
 lines=[line for line in re.sub(r'\x1b\[[0-9;]*m','',r.stdout).splitlines() if line.startswith(prefixes)]
 data=list(csv.DictReader(io.StringIO('\n'.join(lines))))
 if len(data)!=1:raise RuntimeError(label+': expected single CSV result')
 return data[0]
try:
 for count in [100000,1000000]:
  for trial in range(4):
   directory=out/('checkpoint-'+str(count)+'-'+str(trial))
   for phase in ['write','load']:
    row=run(f'metadata-{count}-{trial}-{phase}',[str(new/'metadata_bench'),phase,str(directory),str(count)],('phase,','write,','load,'))
    if trial:rows.append(dict(suite='metadata',variant='metadata',trial=trial,**row))
   # Data validated by the independent loader; raw CSV remains the evidence.
   (directory/'checkpoint.1').unlink();directory.rmdir()
  print('metadata '+str(count)+' passed',flush=True)
 for count in [100000,1000000]:
  variants=[('baseline',old/'kyte_localkv_bench'),('metadata',new/'kyte_localkv_bench')]
  for trial in range(4):
   order=variants[trial%2:]+variants[:trial%2]
   results=[]
   for label,binary in order:
    row=run(f'localkv-{count}-{trial}-{label}',[str(binary),'kv',str(count),'5000000'],('implementation,','MemoryLocalKV,'))
    results.append(row['checksum'])
    if trial:rows.append(dict(suite='localkv',variant=label,trial=trial,**row))
   assert len(set(results))==1
  print('localkv '+str(count)+' passed',flush=True)
 keys=list(dict.fromkeys(k for row in rows for k in row))
 with (out/'results.csv').open('w') as f:
  writer=csv.DictWriter(f,fieldnames=keys);writer.writeheader();writer.writerows(rows)
 manifest['status']='passed'
finally:(out/'provenance.json').write_text(json.dumps(manifest,indent=2)+'\n')
