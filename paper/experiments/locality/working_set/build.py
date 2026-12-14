from pathlib import Path
import json
import sys
import hashlib
import subprocess

root=Path(__file__).resolve().parent
build=root.parent
original=json.loads((build/"route-e1-path-pilot/build.json").read_text())["compile"]
base=original[:original.index("-o")]
up=build/"route-baselines/rocksdb-8.1.1-6a436150"
provenance={}
for v in (80,256):
    common=root/("client"+str(v)+".o")
    client_flags=["g++","-std=c++17","-O3","-march=native","-DNDEBUG","-pthread","-DVALUE_BYTES="+str(v)]
    subprocess.run([*client_flags,"-c",str(root/"scale_client.cc"),"-o",str(common)],check=True)
    provenance[v]=dict(client_flags=client_flags,common_sha256=hashlib.sha256(common.read_bytes()).hexdigest(),binaries={})
    for role in ("route","upstream"):
        if role=="route":
            flags=[*base,"-DROUTE"]
            lib=build/"route-restart-candidate/librocksdb.a"
        else:
            paper=str(build/"route-paper-worktree")
            flags=[s.replace(paper,str(up/"src")) for s in base]
            lib=up/"build/librocksdb.a"
        obj=root/(role+str(v)+"_adapter.o")
        if sys.argv[1:]!=['link']:
            subprocess.run([*flags,"-DVALUE_BYTES="+str(v),"-std=c++17","-c",str(root/"rocks_adapter.cc"),"-o",str(obj)],check=True)
        exe=root/(role+str(v))
        subprocess.run(["g++","-pthread",str(common),str(obj),str(lib),"-ldl","-lgflags","-lrt","-o",str(exe)],check=True)
        provenance[v]["binaries"][role]=hashlib.sha256(exe.read_bytes()).hexdigest()
(root/"provenance.json").write_text(json.dumps(provenance,indent=2)+'\n')
