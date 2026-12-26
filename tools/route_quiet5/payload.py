"""Create and unpack the private, non-Git inputs for a new Quiet5 run."""
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
BASE = "4aa875a677079be8a58d18d524516617fb66b651"
LIB = "159573c8200ddf1eaf80b313f65f210de0d14029059362a99c391551dd6912ce"
SOURCE = "21c81308d9042258c3f4ccab240d6ede0cb86bc20b990280bdae813c1eb4827e"
NAME = "RouteLSM-quiet5-inputs.tar.zst"
OLD = "route-p0-postpeers"
CLIENT = "route-p0-continue"


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def engine_tree(commit):
    # A shallow checkout works too. Pin blobs and modes, not the local branch name.
    lines = sp.check_output(["git", "ls-tree", "-rz", commit], cwd=ROOT).split(b"\0")
    rows = [r for r in lines if r and r.split(b"\t", 1)[1] != b".gitignore" and
            not r.split(b"\t", 1)[1].startswith((b"paper/", b"docs/", b"tools/route_quiet5/"))]
    return hashlib.sha256(b"\0".join(rows)).hexdigest()


def sources(q):
    build = q.parent
    # No prior run state, accepted/rejected windows, copied DBs or machine binaries.
    for path in sorted(q.iterdir()):
        if path.suffix in (".sh", ".py", ".md", ".cc") and path.name != "smoke.py":
            yield path, "template/" + path.name
    for name in ("source.json", "plan.csv"):
        yield q/name, "template/" + name
    for folder in ("client", "prior", "bits/prior"):
        for path in sorted((q/folder).rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                yield path, "template/" + str(path.relative_to(q))
    for folder in ("bits", "regress"):
        for path in sorted((q/folder).iterdir()):
            if path.suffix in (".md", ".py", ".cc", ".sh", ".patch"):
                yield path, "template/" + str(path.relative_to(q))
    for name in ("build.py", "campaign.py", "independent.cc", "source.json"):
        yield build/CLIENT/name, CLIENT + "/" + name
    for name in ("inventory.json", "preregistered.json", "preregistered.sha256"):
        yield q/name, "origin/" + name
    for name in ("librocksdb.a", "compile_commands.json"):
        yield build/"ch5-dec22/lib"/name, "origin/" + name
    yield build/OLD/"plan.csv", OLD + "/plan.csv"

    inventory = json.loads((q/"inventory.json").read_text())
    for index in range(7):
        slot = f"data/s{index}" if index else "pilot/s1"
        src = build/OLD/slot
        info = inventory[str(index)]
        for name in list(info["evidence"]) + (["final.json", "frozen.json"] if index else ["inventory"]):
            yield src/name, f"{OLD}/{slot}/{name}"
        tables = {p.name for p in (src/"db").glob("*.sst")}
        require(tables == set(info["tables"]), f"SST membership: {slot}")
        for path in sorted((src/"db").iterdir()):
            if path.name in ("LOCK", "LOG") or path.name.startswith(("LOG.old", "rocksdb-")):
                continue
            yield path, f"{OLD}/{slot}/db/{path.name}"

    # Optional offline plotting libraries, selected only after an ABI/import check.
    lib = build/"route-dec12/py"
    for path in sorted(lib.rglob("*")):
        rel = path.relative_to(lib)
        if (path.is_file() and "__pycache__" not in rel.parts and
                not rel.parts[0].startswith(("pypdf", "bin", "share")) and
                path.suffix != ".pyc" and "tests" not in rel.parts):
            yield path, "plotting/" + str(rel)


def check_frozen(folder, files):
    snap = json.loads((folder/"origin/inventory.json").read_text())
    original = json.loads((folder/"template/source.json").read_text())
    registered = json.loads((folder/"origin/preregistered.json").read_text())
    require(registered["commit"] == BASE and registered["library"] == LIB, "baseline identity")
    require(files["origin/librocksdb.a"] == LIB, "original static archive")
    require(files["template/source.json"] == files[CLIENT+"/source.json"] == SOURCE, "snapshot identity")
    require(registered["inputs"]["inventory.json"] == files["origin/inventory.json"], "frozen manifest")
    for key, value in registered["inputs"].items():
        if "template/" + key in files:
            require(files["template/" + key] == value, key)
    models = hashlib.sha256()
    for index in range(7):
        slot = f"data/s{index}" if index else "pilot/s1"
        prefix = f"{OLD}/{slot}/"
        info = snap[str(index)]
        require({k: v[1] for k, v in info["tables"].items()} == original[str(index)]["tables"], slot)
        for name, (size, value) in info["tables"].items():
            key = prefix+"db/"+name
            require(files[key] == value and (folder/key).stat().st_size == size, key)
        for name, value in info["evidence"].items():
            require(files[prefix+name] == value, name)
        if index:
            models.update((folder/prefix/"model.csv").read_bytes())
    require(models.hexdigest() == "59a86d73542a9fd81bf6b027a46e890d4252df7d31283f3ae9668c00427cdb03",
            "concatenated six-load model")
    print("Verified seven snapshots,", sum(len(x["tables"]) for x in snap.values()), "SSTs", flush=True)


def pack(q, output):
    q = q.resolve()
    require(engine_tree(BASE) == engine_tree("HEAD"), "engine differs from original build")
    require(digest(q/"preregistered.json") == (q/"preregistered.sha256").read_text().split()[0],
            "preregistration checksum")
    entries = list(sources(q))
    require(all(p.is_file() and not p.is_symlink() for p, _ in entries), "non-regular input")
    manifest = {k: digest(p) for p, k in entries}
    require(len(manifest) == len(entries), "duplicate input")
    require(manifest["origin/librocksdb.a"] == LIB and manifest["template/source.json"] == SOURCE,
            "unexpected library or source")
    info = json.dumps(dict(version=1, base=BASE, tree=engine_tree(BASE), files=manifest),
                      indent=1, sort_keys=True).encode()
    output.mkdir(exist_ok=True, parents=True)
    dest = output/NAME
    require(not dest.exists(), f"{dest} already exists")
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        path = Path(tmp)/NAME
        with sp.Popen(["zstd", "-q", "-1", "-T1", "-o", path], stdin=sp.PIPE) as proc:
            with tarfile.open(mode="w|", fileobj=proc.stdin, bufsize=1024**2) as tar:
                item = tarfile.TarInfo("MANIFEST.json")
                item.size = len(info)
                tar.addfile(item, io.BytesIO(info))
                for p, name in entries:
                    item = tarfile.TarInfo(name)
                    item.size = p.stat().st_size
                    item.mode = 0o755 if name.endswith(".sh") else 0o644
                    with p.open("rb") as stream:
                        tar.addfile(item, stream)
            proc.stdin.close()
            require(proc.wait() == 0, "zstd failed")
        path.rename(dest)
    (output/(NAME+".sha256")).write_text(f"{digest(dest)}  {NAME}\n")
    print(dest, dest.stat().st_size, "bytes", len(entries), "files")


def unpack(path, destination):
    expected = path.with_name(path.name + ".sha256").read_text().split()[0]
    require(digest(path) == expected, "transfer archive checksum")
    require(not destination.exists(), f"{destination} already exists; choose a fresh directory")
    destination.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as parent:
        folder = Path(parent)/"payload"
        folder.mkdir()
        seen = {}
        with sp.Popen(["zstd", "-qdc", path], stdout=sp.PIPE) as proc:
            with tarfile.open(mode="r|", fileobj=proc.stdout, bufsize=1024**2) as tar:
                for i, member in enumerate(tar):
                    key = member.name
                    require(member.isfile() and not Path(key).is_absolute() and ".." not in Path(key).parts,
                            f"invalid member: {key}")
                    dst = folder/key
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    with tar.extractfile(member) as src, dst.open("xb") as target:
                        shutil.copyfileobj(src, target, 1024**2)
                    if i == 0:
                        require(key == "MANIFEST.json", "manifest must be first")
                        manifest = json.loads(dst.read_text())
                        require(manifest["version"] == 1 and manifest["base"] == BASE, "unknown format")
                        require(manifest["tree"] == engine_tree("HEAD"), "clone does not match engine sources")
                        continue
                    if key.endswith(".sh"):
                        dst.chmod(0o755)
                    seen[key] = digest(dst)
                    require(manifest["files"][key] == seen[key], key)
            while proc.stdout.read(1024**2):
                pass
            require(proc.wait() == 0, "archive decompression")
        require(seen == manifest["files"], "missing files")
        check_frozen(folder, seen)
        folder.rename(destination)
    print("Unpacked", destination)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("Usage: python3 -B payload.py LOCAL_QUIET5_DIRECTORY OUTPUT_DIRECTORY")
    pack(Path(sys.argv[1]), Path(sys.argv[2]))
