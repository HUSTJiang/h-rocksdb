"""Select the author artifact's RemixDB mode and link the common point client."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("author", type=Path, help="Clean checkout of SheldonZhong/disco")
    parser.add_argument("shared_engine", type=Path, help="Frozen Disco/Remix author library, or new library with --build-engine")
    parser.add_argument("client", type=Path, help="Same e2_client object as the other engines")
    parser.add_argument("out", type=Path)
    parser.add_argument("--build-engine", action="store_true", help="Build both peer executables from the clean author checkout")
    parser.add_argument("--table-bloom", action="store_true", help="Forward the table Bloom option in a private source copy for the sensitivity control")
    args = parser.parse_args()
    author = args.author.resolve()
    commit = subprocess.check_output(["git", "-C", author, "rev-parse", "HEAD"], text=True).strip()
    assert commit == "a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6"
    library = args.shared_engine.resolve()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if args.table_bloom and not args.build_engine:
        parser.error("--table-bloom applies only to a source build")
    if args.build_engine:
        if library.exists() or library.parent != out:
            parser.error("--build-engine requires a new shared library in the output directory")
        subprocess.run(["git", "-C", author, "diff", "--exit-code", "HEAD", "--"], check=True)
        sources = ["lib", "kv", "wh", "pkeys", "logger", "blkio", "sst", "bt", "common", "msstv", "msstz", "fs"]
        (out / "author").symlink_to(author, target_is_directory=True)
        adapter = HERE / "disco_adapter.c"
        assert digest(adapter) == "68374faf75d75d5bf81a515b4ee492ec768c86197e8026c91ce65c0dcd8246a7"
        modules = {s: author / (s + ".c") for s in sources}
        if args.table_bloom:
            modules["msstz"] = out / "msstz.c"
            shutil.copyfile(author / "msstz.c", modules["msstz"])
            subprocess.run(["patch", "--batch", modules["msstz"], HERE / "disco-bloom.patch"], check=True)
        subprocess.run(["gcc", "-std=gnu11", "-O3", "-march=native", "-DNDEBUG", "-D_GNU_SOURCE",
                        "-DLIBURING", "-fPIC", "-shared", "-pthread", "-I", out, "-I", author,
                        adapter, *modules.values(), "-o", library, "-luring", "-lm", "-ldl"],
                       check=True)
        disco = out / ("disco_bloom_get" if args.table_bloom else "disco_get")
        subprocess.run(["g++", "-pthread", args.client, library, "-o", disco], check=True)
    else:
        assert digest(library) == "88efeecfd1ef2658a14085af18a233b6c9b45cff61f2a3b14b57961b0a1f156b"
    obj = out / "remix_open.o"
    subprocess.run(["gcc", "-std=gnu11", "-O3", "-DNDEBUG", "-march=native", "-fPIC",
                    "-I", author, "-c", HERE / "remix_open.c", "-o", obj], check=True)
    subprocess.run(["g++", "-pthread", args.client, obj, library, "-o", out / "remix_get"], check=True)
    if args.build_engine:
        manifest = {"author_commit": commit, "adapter_sha256": digest(adapter), "client_sha256": digest(args.client),
                    "table_bloom_variant": args.table_bloom, "library_sha256": digest(library), "disco_sha256": digest(disco),
                    "remix_sha256": digest(out / "remix_get")}
        (out / "rebuilt.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()
