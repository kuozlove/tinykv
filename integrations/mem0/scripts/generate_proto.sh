#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
PYTHON="${PYTHON:-python3}"
cd "$HERE/.."
"$PYTHON" -m grpc_tools.protoc \
  -I proto \
  --python_out=mem0_tinykv/proto \
  --grpc_python_out=mem0_tinykv/proto \
  proto/rawkv.proto
python3 - <<'PY'
from pathlib import Path
p = Path('mem0_tinykv/proto/rawkv_pb2_grpc.py')
s = p.read_text()
s = s.replace('import rawkv_pb2 as rawkv__pb2', 'from . import rawkv_pb2 as rawkv__pb2')
p.write_text(s)
PY
