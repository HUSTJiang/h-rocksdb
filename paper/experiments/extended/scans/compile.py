"""Build two epoch scan readers, both with range-iterator alignment."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys
HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
sys.path.insert(0,str(EX))
from peers.run import require,sha,write


def inputs():
    return {str(k.relative_to(EX)):sha(k) for k in (
            HERE/"compile.py",HERE/"slot.patch",HERE/"group.patch",EX/"ycsb/compiler.json")}


def build(root,out,parent):
    tree=root/"route-paper-worktree"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    flags += ["-std=c++17","-I",tree,"-I",tree/"include"]
    manifest=dict(sources=inputs(),parent=sha(parent),arms={})
    for arm in ("control","group"):
        path=out/arm
        lib=path/"librocksdb.a"
        path.mkdir(parents=True)
        shutil.copyfile(parent,lib)
        objects={}
        for name,file in (("slot","db/version_set.cc"),("group","db/db_impl/db_impl.cc")):
            obj=path/(Path(file).name+".o")
            src=path/file
            src.parent.mkdir(exist_ok=True,parents=True)
            shutil.copyfile(tree/file,src)
            if name=="slot" or arm=="group":
                sp.run(["patch","--fuzz=0","-p1","-i",HERE/(name+".patch")],cwd=path,check=True)
            if name=="slot" and arm=="group":
                shutil.copyfile(out/"control"/obj.name,obj)
            else:
                sp.run([*flags,f"-fmacro-prefix-map={path}/={tree}/","-c",src,"-o",obj],check=True)
            require(sp.check_output(["ar","t",lib],text=True).splitlines().count(obj.name)==1,"object")
            sp.run(["ar","rs",lib,obj],check=True)
            require(sp.check_output(["ar","p",lib,obj.name])==obj.read_bytes(),"archive member")
            objects[name]=dict(prior=sha(tree/file),source=sha(src),object=sha(obj))
        manifest["arms"][arm]=dict(library=sha(lib),objects=objects)
        print(arm,sha(lib),flush=True)
    write(out/"build.json",manifest)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/scan-lib"))
    p.add_argument("--parent",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})
