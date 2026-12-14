#!/usr/bin/env python3
"""Stage the RouteLSM manuscript, compile it, and optionally publish its PDF and Overleaf ZIP."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
BASE = DOCS / "RouteLSM__Compact_Source_Navigation_for_Overlapping_SSTables.zip"
ATTACHMENTS = ("ACM-Reference-Format.bst", "acmart.cls", "pvldb.sty", "route_lsm.bib")


def build(args):
    source = args.source.resolve()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix="typeset-", dir=work))
    main = source.read_bytes()
    text = re.sub(r"(?<!\\)%[^\n]*", "", main.decode("utf-8"))
    figures = re.findall(r"\\includegraphics(?:\[[^\]]*\])?\{([^}]+)\}", text)
    dependencies = list(dict.fromkeys([*ATTACHMENTS, *figures]))
    (stage / "main.tex").write_bytes(main)
    with zipfile.ZipFile(args.base) as archive:
        for name in dependencies:
            relative = Path(name)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError(f"Unsafe dependency path {relative}")
            local = source.parent / relative
            target = stage / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(local.read_bytes() if local.is_file() else archive.read(name))

    env = dict(os.environ)
    if args.tex_bin:
        env["PATH"] = str(args.tex_bin.resolve()) + os.pathsep + env["PATH"]
    for setting in ("TEXMFVAR", "TEXMFCONFIG", "TEXMFCACHE", "VARTEXFONTS", "TEXMFHOME"):
        directory = work / "tex-state" / setting.lower()
        directory.mkdir(parents=True, exist_ok=True)
        env[setting] = str(directory)
    pdf_engine = ["pdflatex", "-interaction=nonstopmode", "-halt-on-error",
                  "-file-line-error", "-no-shell-escape", "main.tex"]
    for i, command in enumerate((pdf_engine, ["bibtex", "main"], pdf_engine, pdf_engine), start=1):
        transcript = stage / f"pass-{i}.txt"
        with transcript.open("wb") as stream:
            result = subprocess.run(command, env=env, cwd=stage, stdout=stream, stderr=subprocess.STDOUT)
        if result.returncode:
            raise RuntimeError(f"{command[0]} failed, see {transcript}")

    log = (stage / "main.log").read_text(errors="replace")
    bib = (stage / "main.blg").read_text(errors="replace")
    warnings = [line for line in log.splitlines() if any(x in line for x in
                ("Overfull ", "Underfull ", "Warning:", "undefined", "Rerun to", "Missing character:"))]
    (stage / "layout-warnings.txt").write_text("\n".join(warnings) + "\n")
    fatal = re.search(r"undefined (?:references|citations)|Citation .*? undefined|Reference .*? undefined|"
                      r"multiply[- ]defined|Rerun to get|Missing character:", log, re.IGNORECASE)
    if fatal or re.search(r"\berror message", bib):
        raise RuntimeError(f"Unresolved typesetting problem; see {stage}")
    package = stage / "RouteLSM_revised_overleaf.zip"
    supplied = ["main.tex", *dependencies]
    with zipfile.ZipFile(package, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        with zipfile.ZipFile(args.base) as original:
            for entry in original.infolist():
                if entry.filename not in supplied:
                    archive.writestr(entry, original.read(entry))
        for name in supplied:
            archive.write(stage / name, arcname=name)
    with zipfile.ZipFile(package) as archive:
        if archive.testzip() or archive.read("main.tex") != main:
            raise RuntimeError("Source package verification failed")
    if args.publish:
        if source.read_bytes() != main:
            raise RuntimeError("Source changed during compilation; rerun before publishing")
        for incoming, output_name in ((stage / "main.pdf", "RouteLSM_revised.pdf"),
                                      (package, "RouteLSM_revised_overleaf.zip")):
            with tempfile.NamedTemporaryFile(dir=DOCS, delete=False) as output:
                with incoming.open("rb") as stream:
                    shutil.copyfileobj(stream, output)
            os.chmod(output.name, 0o644)
            os.replace(output.name, DOCS / output_name)
    print(f"Source SHA-256 {hashlib.sha256(main).hexdigest()}")
    print(f"Build, warnings, and archive in {stage}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DOCS / "main.tex")
    parser.add_argument("--base", type=Path, default=BASE, help="Original upload with class, style, bibliography and figures")
    parser.add_argument("--work", type=Path, default=ROOT / "build" / "route-overleaf-dec01")
    parser.add_argument("--tex-bin", type=Path, help="Optional private TeX Live binary directory")
    parser.add_argument("--publish", action="store_true", help="Install new artifacts in docs after checks")
    build(parser.parse_args())
