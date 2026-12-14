"""Differential read histories with the actual objects and an untimed counter build."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess as sp
import tempfile

import build_positions as b

CASES=("stream","reuse","trace")
SOURCE=b.HERE/"probe.cc"
ANCHOR="    const bool reuse = slot && slot->Matches(admission_identity_, key);"
HOOK="""
    if (slot) {
      const bool same = slot->Matches(slot->reader, key);
      ::ObservePosition(reuse, slot->reader != 0 && !same,
                        slot->reader != 0 && !reuse && same);
    }"""


def inputs():
    return {n.name:b.sha(n) for n in (Path(__file__),SOURCE)}


def test(a):
    w=a.work.resolve()
    root=a.root.resolve()
    lib=w/"recovery-bin/librocksdb.a"
    d=a.bin.resolve()
    frame=w/"reader-bin/both"
    source=d/"reuse"/b.STORAGE/b.POINT
    tree=root/"route-paper-worktree"
    p=b.read(d/"build.json")
    b.lineage(p,False)
    mt=w/"bloom-bin/once/route/memtable.cc.o"
    objects=[frame/(n+".o") for n in b.reader.FILES[:4:2]]
    old=frame/"read_table.cc.o"
    new=d/"reuse/read_table.cc.o"
    expected={lib:p["reader"]["library"],d/"adapter.cc":p["adapter"],d/"ahead.cc":p["cursor"],
              mt:p["filter"]["objects"]["once"]["route"],new:p["object"],source:p["point"]}
    expected.update({o:p["reader"]["objects"]["both"][o.name] for o in (*objects,old)})
    b.require(all(b.sha(file)==value for file,value in expected.items()),"same reader and tables")
    data=dict(sources=inputs(),build=b.sha(d/"build.json"),executables={},cases={})
    flags=b.read(b.EX/"ycsb/compiler.json")["compile"]
    a.output.mkdir(parents=True)
    out=a.output.resolve()
    code=source.read_text()
    b.require(code.count(ANCHOR)==1,"counter sites")
    instrument=out/"count.cc"
    instrument.write_text("void ObservePosition(bool,bool,bool);\n"+
                          code.replace(ANCHOR,ANCHOR+HOOK))
    counted=out/"count.o"
    sp.run([*flags,"-std=c++17","-I",frame,"-I",tree,"-I",tree/"include",
            "-c",instrument,"-o",counted],check=True)
    flags=[*flags,"-std=c++17","-I",d,"-I",root/"route-peer-c/bin","-I",b.EX/"point",
           "-I",b.EX/"heads/confirm","-I",b.EX/"heads","-I",b.EX/"service","-I",b.EX/"wal",
           "-DROUTE","-I",root/"route-restart-candidate/src/include","-I",tree,"-I",tree/"include"]
    plain=out/"plain.o"
    sp.run([*flags,"-c",SOURCE,"-o",plain],check=True)
    for name,reader in zip(CASES,(old,new,counted),strict=True):
        first=plain
        if name=="trace":
            first=out/"trace.o"
            sp.run([*flags,"-DRECORD_POSITIONS","-c",SOURCE,"-o",first],check=True)
        target=out/name
        sp.run(["g++","-pthread",first,mt,*objects,reader,lib,"-ldl","-lgflags","-lrt","-o",target],
               check=True)
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            result=sp.run([target,tmp],env=os.environ|b.policy("linked"),capture_output=True,text=True)
        data["executables"][name]=b.sha(target)
        if result.returncode:
            raise ValueError((name,result.returncode,result.stderr[-920:]))
        data["cases"][name]=result.stdout
        print(name,result.stdout,flush=True)
    audit(data,p,False)
    b.write(out/"proof.json",data)


def audit(proof,plan,original):
    b.lineage(plan,original)
    if original:
        b.require(plan==b.read(b.HERE/"checks.json")["build"],"measured config")
    b.require(proof["build"]==b.digest(json.dumps(plan,indent=2)+"\n"),"tested build")
    b.require(proof["sources"]==inputs() and set(proof["executables"])==set(CASES) and
              len(set(proof["executables"].values()))==3,"distinct executables")
    n=8192
    third=(n+2)//3
    fifth=(n+4)//5
    deletes=(n+8)//9
    mult=(n+44)//45
    checks=8*(3*(2*n+third+2*fifth)+n)
    absent=8*(3*third+2*(2*deletes+2*mult))
    line=f"checks={checks} absent={absent}\n"
    cases=proof["cases"]
    b.require(cases["stream"]==cases["reuse"]==line and cases["trace"].startswith(line),
              "read count, snapshot or negative response")
    m=re.fullmatch(r"hits=(\d+) conflicts=(\d+) readers=(\d+)\n",cases["trace"][len(line):])
    b.require(m and all(int(v)>0 for v in m.groups()),"position cache events")
    print("Each reader passed",checks,"queries, including",absent,"negative answers.")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--test",action="store_true")
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--work",type=Path,default=b.WORK)
    p.add_argument("--bin",type=Path,default=b.WORK/"positions-bin")
    p.add_argument("--output",type=Path,default=b.WORK/"positions-check")
    a=p.parse_args()
    if a.test:
        test(a)
    else:
        audit(b.read(b.HERE/"proof.json"),b.read(b.HERE/"checks.json")["build"],True)
