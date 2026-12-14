"""Vary class width on the archived three-file census. No timed windows."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import subprocess as sp

HERE = Path(__file__).resolve().parent
SRC = HERE / "source_map.cc"
WIDTHS = (18, 19, 20, 21, 22, 23, 24)
SEEDS = (101, 202, 303, 43001, 43013, 43037)
FLAGS = ["-std=c++17", "-O2", "-Wall", "-Wextra", "-Werror", "-pthread", "-fno-rtti",
         "-DROCKSDB_PLATFORM_POSIX", "-DROCKSDB_LIB_IO_POSIX", "-DOS_LINUX"]


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def source():
    if sha(SRC) != "2ea1f7e3c1e766ea8ee3438f93f221c55ec2087b1d6996e0c3ddf9bc54272915":
        raise ValueError("Mismatched source-map census")
    s = SRC.read_text()
    def change(old, new):
        nonlocal s
        if s.count(old) != 1:
            raise ValueError(old)
        s = s.replace(old, new)
    change("void replay(uint32_t seed, bool versions)",
           "void replay(uint32_t seed, bool versions, uint8_t bits)")
    change("keys[3]), 22};", "keys[3]), bits};")
    change("owners(1U << 22)", "owners(1U << bits)")
    change('census(seed, layout, "class_b22",', r'''const std::string label = "class_b" + std::to_string(bits);
  census(seed, layout, label.c_str(),''')
    for w in [5, 6]:
        change(f"  compare<{w}>(records, seed, layout, positive, absent, sig);\n", "")
    # Use the production reconstruction and the existing exact-file oracle.
    # Also retain conditional hit counts by the first file that has the key.
    change("  uint64_t false_files = 0;", """  std::array<unsigned, 3> by_file{}, correct{};
  uint64_t false_files = 0;""")
    change('    exact += first == expected;', '''    ++by_file[expected];
    correct[expected] += first == expected;
    exact += first == expected;''')
    change(r'''<< (object ? std::to_string(overflow) : "") << '\n';''',
           r"""<< (object ? std::to_string(overflow) : "");
  for (unsigned i = 0; i < 3; ++i)
    std::cout << ',' << by_file[i] << ',' << correct[i];
  std::cout << '\n';""")
    change(r"overflow_entries\n",r"overflow_entries,n0,c0,n1,c1,n2,c2\n")
    change("    replay(seed, false);\n    replay(seed, true);", """    for (uint8_t width = 18; width <= 24; ++width) {
      replay(seed, false, width);
      replay(seed, true, width);
    }""")
    return s


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("src", type=Path)
    p.add_argument("lib", type=Path)
    p.add_argument("out", type=Path, help="New work directory")
    a = p.parse_args()
    a.out.mkdir()
    unit = a.out / "projection_width.cc"
    unit.write_text(source())
    exe = a.out / "width"
    cmd = ["g++", *FLAGS, "-I", a.src, "-I", a.src / "include", unit, a.lib, "-lgflags", "-o", exe]
    sp.run(cmd, check=True)
    csvfile = a.out / "width.csv"
    with csvfile.open("wb") as f:
        sp.run([exe], stdout=f, check=True)
    n = len(list(csv.DictReader(io.StringIO(csvfile.read_text()))))
    if n != 2 * len(SEEDS) * len(WIDTHS):
        raise ValueError(n)
    meta = dict(compiler=sp.check_output(["g++", "-dumpfullversion"], text=True).strip(),
                flags=FLAGS, driver=sha(unit), library=sha(a.lib), binary=sha(exe),
                census=sha(SRC), csv=sha(csvfile))
    (a.out / "width.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n")
    print(n, "projection reconstructions")


if __name__ == "__main__":
    main()
