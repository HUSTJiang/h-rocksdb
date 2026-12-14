"""Size the request window with the original buffer experiment client."""
import json
from pathlib import Path
import os
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'buffer'))
from run_buffer import plan, scope, OPS, sha

if __name__ == '__main__':
    build, dest = [Path(x).resolve() for x in sys.argv[1:]]
    OPS['B'] = 33_554_432
    cfg = next(c for c in plan(build, dest) if c['engine']=='route' and c['write_buffer_mib']==16)
    cfg.update(load_seed=7517, request_seed=8543, out=str(dest), runner_sha256=sha(Path(__file__)))
    os.environ['YCSB_BUFFER_MIB'] = '16'
    scope(cfg)
    print((dest/'result.json').read_text())
    print([s for s in (dest/'raw.log').read_text().splitlines() if s.startswith('EPOCH ')])
