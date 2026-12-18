# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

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
