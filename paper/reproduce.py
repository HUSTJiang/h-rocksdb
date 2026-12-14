"""Build RouteLSM in a clean directory and recompile its Overleaf archive."""
import argparse
import hashlib
import os
import posixpath
from urllib.parse import unquote
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

HERE = Path(__file__).resolve().parent
PAPER = "RouteLSM.pdf"
SUPPLEMENT = "experiments/controls.pdf"
PACKAGE = "RouteLSM_Overleaf_revised.zip"
TYPESET = "RouteLSM_typesetting.zip"
ASSETS = {"ACM-Reference-Format.bst","acmart.cls","pvldb.sty","route_lsm.bib"}
SUPPORT = {"dbbench_threads","working_set","ycsb_buffer","candidate_navigation",
           "dbbench_peers","ycsb_peers","probe_cost","scale_ycsb","read_ablation","concurrent_update"}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def digest(f):
    with f.open("rb") as fd:
        return hashlib.file_digest(fd, "sha256").hexdigest()


def typesetting_files():
    keep = ASSETS | {"main.tex", "experiments/controls.tex"}
    body = (HERE/"main.tex").read_text()
    require(not re.search(r"(?m)^% (?:ADD-|TEXT-|ROWS-|PEER|FOLLOW|BUFFER)|Results pending", body),
            "unfinished text in main.tex")
    control = (HERE/"experiments/controls.tex").read_text()
    keep.update(re.findall(r"\{((?:experiments|figures)/[^{}]+\.(?:pdf|tex))\}",body+"\n"+control))
    require(not re.search(r"DRAFT|LAYOUT ONLY|@(?:[A-Z0-9]+)@|\{__\}",body+control),
            "unfinished measurement or layout placeholder")
    return sorted(keep)


def contents():
    manifest = HERE/"review-files.txt"
    if manifest.exists():
        names = manifest.read_text().splitlines()
        require(names == sorted(set(names)) and manifest.name in names, "review inventory")
        require(set(typesetting_files()) <= set(names), "missing typesetting inputs")
        require(SUPPLEMENT in names, "missing supplement output in archive inventory")
        for item in names:
            if item == SUPPLEMENT:
                continue  # Built from controls.tex before the full archive is written.
            path = Path(item)
            require(not path.is_absolute() and ".." not in path.parts and (HERE/path).is_file(),item)
        return names
    keep = set(typesetting_files()) | {"README.md", "reproduce.py", "requirements.txt", SUPPLEMENT}
    keep.update("figures/"+n+".pdf" for n in SUPPORT)
    for f in (HERE/"figures").iterdir():
        if f.is_file() and f.suffix in (".svg",".py",".json"):
            keep.add(f.relative_to(HERE).as_posix())
    for f in (HERE/"experiments").rglob("*"):
        path = f.relative_to(HERE)
        if (f.is_file() and "__pycache__" not in path.parts and f.suffix!=".pyc"
                and not any(k.startswith(".") for k in path.parts)):
            keep.add(path.as_posix())
    for name in keep:
        path=Path(name)
        require(not path.is_absolute() and ".." not in path.parts and (name == SUPPLEMENT or (HERE/path).is_file()),name)
    return sorted(keep)


def typeset(folder, supplement, suffix):
    target = "controls" if supplement else "main"
    source = "experiments/controls.tex" if supplement else "main.tex"
    pdf = ["pdflatex", "-halt-on-error", "-file-line-error", "-no-shell-escape",
           "-interaction=nonstopmode", source]
    commands = [pdf]*3 if supplement else [pdf,["bibtex","main"],pdf,pdf,pdf]
    env = os.environ.copy()
    for i, cmd in enumerate(commands):
        transcript = folder/f"{target}-{suffix}-{i}.txt"
        with transcript.open("wb") as f:
            result = subprocess.run(cmd, env=env, cwd=folder, stdout=f, stderr=subprocess.STDOUT)
        if result.returncode:
            raise RuntimeError(f"Failed {cmd[0]}, see {transcript}")
    log = (folder/(target+".log")).read_text(errors="replace")
    errors = [v for v in log.splitlines() if any(w in v for w in (
        "Overfull ", "Missing character:", "undefined references", "undefined citations",
        "Rerun to get", "multiply defined", "Citation " , "Reference `"))]
    require(not errors, f"{target} layout problems {errors}")
    if not supplement:
        bib=(folder/"main.blg").read_text(errors="replace")
        require(not re.search("Warning--|error message",bib), "check main.blg")
    return folder/(target+".pdf")


def audit(first, second, supplement):
    from pypdf import PdfReader
    import pypdfium2 as pdfium
    one,two=PdfReader(first),PdfReader(second)
    text=[p.extract_text() for p in one.pages]
    require(text == [p.extract_text() for p in two.pages], "different text on rebuild")
    require(all(len(t.strip())>180 for t in text), "unexpected empty page")
    if not supplement:
        where=next((i for i,t in enumerate(text) if re.search(r"\bREFERENCES\b",t)),None)
        require(where is not None and where<=12, "body exceeds 12 pages")
        require(all(k in "\n".join(text).upper() for k in ("ABSTRACT","INTRODUCTION",
                    "BACKGROUND AND MOTIVATION","DESIGN","IMPLEMENTATION","EVALUATION",
                    "RELATED WORK","DISCUSSION","CONCLUSION")), "missing section")
        require(where<12 or text[where].lstrip().startswith("REFERENCES"),
                "text before references on page 13")
    else:
        n=len(text)
        for doc in (one,two):
            require(len(doc.outline)==n,"supplement bookmark count")
            for i,entry in enumerate(doc.outline):
                require(entry.title.startswith(f"{i+1}. ") and
                        doc.get_destination_page_number(entry)==i, "supplement bookmark order")
        for i,t in enumerate(text):
            require(f"{i+1:02d} / {n:02d}" in t.splitlines()[0],"supplement folio")
    a,b=pdfium.PdfDocument(first),pdfium.PdfDocument(second)
    try:
        for i in range(len(text)):
            image=a[i].render(scale=1.5).to_pil().convert("RGB")
            other=b[i].render(scale=1.5).to_pil().convert("RGB")
            require(image.size==other.size and image.tobytes()==other.tobytes(),f"page {i+1} differs")
    finally:
        a.close()
        b.close()
    print(first.name,len(text),"pages, matching text and pixels")


def round_trip(source, names, archive, unpacked):
    with zipfile.ZipFile(archive,"w",zipfile.ZIP_DEFLATED,compresslevel=8) as z:
        for k in names:
            z.write(source/k,k)
    with zipfile.ZipFile(archive) as z:
        require(z.namelist()==names and z.testzip() is None,"archive inventory")
        z.extractall(unpacked)
    for k in names:
        require(digest(source/k)==digest(unpacked/k),"unpack "+k)


def links(folder, names):
    checked = 0
    files = set(names)
    dirs = {str(p) for k in names for p in Path(k).parents}
    for k in names:
        if not k.endswith(".md"):
            continue
        text=(folder/k).read_text(encoding="utf-8")
        for raw in re.findall(r"\[[^]]*\]\(([^)\n]+)\)",text):
            if raw.startswith(("https:", "http:", "#", "mailto:")):
                continue
            path=unquote(raw.split("#",1)[0])
            name=posixpath.normpath(posixpath.join(posixpath.dirname(k),path))
            require(name in files or name in dirs, f"missing target {raw} from {k}")
            checked+=1
    print(checked,"local links in packaged Markdown verified")


def build(work, check, out):
    # Build in a new directory without inherited auxiliary files.
    names=contents()
    initial=work/"initial"
    initial.mkdir()
    for k in names:
        if k == SUPPLEMENT:
            continue
        dest=initial/k
        dest.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(HERE/k,dest)
    main=typeset(initial,False,1)
    sup=typeset(initial,True,1)
    shutil.copyfile(sup, initial/SUPPLEMENT)
    archive=work/PACKAGE
    rebuilt=work/"unpacked"
    round_trip(initial,names,archive,rebuilt)
    light=work/TYPESET
    small=work/"typesetting"
    needed=typesetting_files()
    require(set(needed) <= set(names),"all TeX dependencies present")
    round_trip(initial,needed,light,small)
    if check:
        links(rebuilt,names)
        subprocess.run([sys.executable, "-B", "experiments/verify_results.py"],cwd=rebuilt,check=True)
    for k in names:
        require(digest(initial/k)==digest(rebuilt/k),"unpack "+k)
        if k != SUPPLEMENT:
            require(digest(initial/k)==digest(HERE/k),"changed during compilation "+k)
    if check:
        audit(main,typeset(rebuilt,False,2),False)
        audit(sup,typeset(rebuilt,True,2),True)
        audit(main,typeset(small,False,3),False)
        audit(sup,typeset(small,True,3),True)
    for path,name in [(sup,SUPPLEMENT),(main,PAPER),(archive,PACKAGE),(light,TYPESET)]:
        dest=out/name
        dest.parent.mkdir(parents=True,exist_ok=True)
        # Install only finalized files. Keep the live project usable on a failed pass.
        with tempfile.NamedTemporaryFile(dir=dest.parent,delete=False) as temp:
            with path.open("rb") as src:
                shutil.copyfileobj(src,temp)
        os.chmod(temp.name,0o644)
        os.replace(temp.name,dest)
        print(name,digest(dest))
    print(len(names),"source and evidence files,",len(needed),"typesetting inputs")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--work",type=Path,help="Parent for a new isolated compilation directory")
    p.add_argument("--out",type=Path,default=HERE,help="Directory for the two PDFs and the ZIP")
    p.add_argument("--check",action="store_true",help="Check evidence, rebuild ZIP and compare every page")
    a=p.parse_args()
    if a.work:
        a.work.mkdir(exist_ok=True,parents=True)
    folder=Path(tempfile.mkdtemp(prefix="routelsm-",dir=a.work)).resolve()
    print("Build logs",folder,flush=True)
    build(folder,a.check,a.out.resolve())
