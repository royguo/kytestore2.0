#!/usr/bin/env python3
"""Build an attribution experiment in an isolated source copy.

Never modifies the working tree. no-crc is NOT a production option. The copied
header patch and all binary hashes must accompany any reported result.
"""
import argparse,difflib,os,shutil,subprocess
from pathlib import Path
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--output',type=Path,required=True);p.add_argument('--reference-build',type=Path,required=True)
p.add_argument('--no-crc',action='store_true');p.add_argument('--quantum',type=int)
scan=p.add_mutually_exclusive_group()
scan.add_argument('--scan-small-spdk-blobs',action='store_true',
                  help='create one-cluster spdk blobs with the conservative recovery path')
scan.add_argument('--scan-all-spdk-blobs',action='store_true',
                  help='use conservative recovery for every new spdk blob in the experiment')
scan.add_argument('--append-recovery',action='store_true',
                  help='compare recovery policies on isolated copies of append-only crash images')
p.add_argument('--target',choices=['chunkserver_bench','kytestore_chunkserver'],default='chunkserver_bench')
a=p.parse_args();root=Path(__file__).resolve().parents[2];a.output=a.output.resolve()
if a.output==root or root in a.output.parents:p.error('experiment output must be outside the source repository')
a.output.mkdir(parents=True,exist_ok=False)
source=a.output/'source';source.mkdir()
for name in ['include','src','tests','proto','scripts','tools','cmake']:
 if (root/name).is_dir():shutil.copytree(root/name,source/name,ignore=shutil.ignore_patterns('results','__pycache__'))
for name in ['CMakeLists.txt','README.md']:
 shutil.copy2(root/name,source/name)
patch=[]
def change(rel,fn):
 path=source/rel;old=path.read_text();new=fn(old);assert old!=new;path.write_text(new)
 patch.extend(difflib.unified_diff(old.splitlines(True),new.splitlines(True),fromfile='a/'+rel,tofile='b/'+rel))
if a.no_crc:
 def skip(s):
  s=s.replace('*crc=kyte::v2::local::ExtendCrc32c(*crc,{p,static_cast<size_t>(n)});','*crc=*crc;')
  s=s.replace('crc=kyte::v2::local::ExtendCrc32c(crc,part.substr(0,n));','crc=crc;')
  return s
 change('include/kyte/photon_wire.h',skip) # Header CRC, framing, length checks and page CRC unchanged.
if a.quantum:
 change('include/kytestore/protocol/chunk_rpc.h',lambda s:s.replace('kWorkQuantum=1U<<20','kWorkQuantum='+str(a.quantum)+'ULL'))
if a.scan_small_spdk_blobs or a.scan_all_spdk_blobs:
 proof='false' if a.scan_all_spdk_blobs else 'options.preallocate && opts.num_clusters>1'
 change('src/chunkserver/spdk_chunk.cc',lambda s:s.replace(
     '  locator.check_empty_header=options.preallocate;',
     f'  locator.check_empty_header={proof};').replace(
     '    header.WriteEmpty(*header_page.data);',
     '    ChunkHeader{id,creation_epoch,options,true}.WriteEmpty(*header_page.data);'))
if a.append_recovery:
 recovery_patch=(root/'tests/experiments/append_recovery.patch').read_text()
 subprocess.run(['patch','-p1','--fuzz=0'],input=recovery_patch,text=True,cwd=source,check=True)
 patch.append(recovery_patch)
(a.output/'experiment.patch').write_text(''.join(patch))
keys=['PHOTON_ROOT','LIBAIO_INCLUDE_DIR','LIBAIO_LIBRARY','SPDK_ROOT','Protobuf_INCLUDE_DIR','Protobuf_LIBRARY','Protobuf_LITE_LIBRARY','Protobuf_PROTOC_EXECUTABLE']
args=[];config={}
for line in (a.reference_build/'CMakeCache.txt').read_text().splitlines():
 if line.split(':')[0] in keys:
  key=line.split(':')[0];value=line.split('=',1)[1];config[key]=value;args+=['-D'+key+'='+value]
env=os.environ.copy()
# Reuse dependency paths from the reference build and retain caller linker overrides.
env['LD_LIBRARY_PATH']=str(Path(config['Protobuf_LIBRARY']).parent)+':'+env.get('LD_LIBRARY_PATH','')
env['LIBRARY_PATH']=str(Path(config['LIBAIO_LIBRARY']).parent)+':'+env.get('LIBRARY_PATH','')
build=a.output/'build'
subprocess.run(['cmake','-S',str(source),'-B',str(build),'-G','Ninja','-DCMAKE_BUILD_TYPE=Release','-DBUILD_TESTING=OFF','-DKYTE_BUILD_BENCHMARKS=ON','-DKYTE_ENABLE_PHOTON=ON','-DKYTE_ENABLE_SPDK=ON','-DKYTE_ENABLE_FAULT_INJECTION=OFF','-DKYTE_ENABLE_COVERAGE=OFF',*args],env=env,check=True)
subprocess.run(['cmake','--build',str(build),'--target',a.target,'-j4'],env=env,check=True)
