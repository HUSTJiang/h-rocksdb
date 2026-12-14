"""Build the frozen ten-field experiment with one runtime memtable-size switch."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys

YCSB = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(YCSB))
from build import ROOT, sha


def replace_once(text, before, after):
    if text.count(before) != 1:
        raise ValueError(f"Unexpected original binding: {before}")
    return text.replace(before, after)


def binding():
    text = (YCSB / "engine.cc").read_text()
    text = replace_once(text, "#include <chrono>", "#include <chrono>\n#include <cstdlib>")
    text = replace_once(text, "struct Engine {", """struct Engine {
  std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();""")
    text = replace_once(text, "  o.write_buffer_size = o.target_file_size_base = 4U << 20;", """
  const char* size = std::getenv("YCSB_BUFFER_MIB");
  if (!size || (std::string(size) != "4" && std::string(size) != "16"))
    throw std::runtime_error("unexpected YCSB_BUFFER_MIB");
  o.write_buffer_size = std::stoul(size) << 20;
  o.target_file_size_base = 4U << 20;""")
    text = replace_once(text, "  return e.release();", """  auto current = e->db->GetOptions(e->index());
  std::cout << "CONFIG " << current.write_buffer_size << " "
            << current.target_file_size_base << std::endl;
  return e.release();""")
    text = replace_once(text, "  delete e->db;", """#ifdef ROUTE
  const auto m = static_cast<rk::DBImpl*>(e->db)->epoch_engine()->GetMetrics();
  std::cout << "EPOCH flushes=" << m.flush_count
            << " scatter_jobs=" << m.scatter_job_count << " sink_jobs=" << m.sink_job_count
            << " input_sst=" << m.job_input_sst_bytes << " output_sst=" << m.job_output_sst_bytes
            << std::endl;
#endif
  delete e->db;
  std::cout << "LIFETIME " << std::chrono::duration<double>(
      std::chrono::steady_clock::now() - e->start).count() << std::endl;""")
    return text


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--build", default=ROOT / "build", type=Path)
    args, rest = parser.parse_known_args()
    out = args.out.resolve()
    src = out / "binding"
    src.mkdir(parents=True, exist_ok=False)
    for name in ("build.py", "compiler.json", "engine.h", "client.cc"):
        shutil.copyfile(YCSB / name, src / name)
    (src / "engine.cc").write_text(binding())
    subprocess.run([sys.executable, "-B", src / "build.py", "--build", args.build.resolve(),
                    "--out", out, *rest], check=True)
    manifest = json.loads((out / "provenance.json").read_text())
    manifest["spec_sha256"] = sha(out / "workloadb.spec")
    manifest["buffer_builder_sha256"] = sha(Path(__file__))
    (out / "provenance.json").write_text(json.dumps(manifest, indent=2) + "\n")
