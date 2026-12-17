"""Emit hashes only after the workload and its reference answers have been reviewed."""

import hashlib
import json
from pathlib import Path

files = [
    *Path("workloads").glob("*.yaml"),
    *Path("references").glob("*.jsonl"),
    Path("expected.json"),
]
print(
    json.dumps(
        {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in files},
        indent=2,
        sort_keys=True,
    )
)
