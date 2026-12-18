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

"""Kernel-check generated configuration vectors against the generic Lean model."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from cassandra_tokens import assignments, initial_config


def verify(nodes, vnodes, output):
    root = Path(__file__).resolve().parent
    model = root / "proof/TokenRanges.lean"
    aliases = sorted(f"db{i}" for i in range(nodes))
    vectors = assignments(aliases, vnodes)
    output.mkdir(parents=True, exist_ok=True)
    (output / "emitted-config.json").write_text(
        json.dumps({a: initial_config(aliases, a, vnodes) for a in aliases}, indent=2)
        + "\n"
    )
    literal = (
        "["
        + ",\n".join("[" + ", ".join(map(str, vectors[a])) + "]" for a in aliases)
        + "]"
    )
    source = (
        model.read_text()
        + f"""
namespace LabTokens
def emittedTokens : List (List Int) := {literal}
theorem emitted_vectors_match_proved_assignment :
    emittedTokens = List.ofFn (fun n : Fin {nodes} =>
        assignedTokens {nodes} {vnodes} n.val) := by decide
#print axioms emitted_vectors_match_proved_assignment
end LabTokens
"""
    )
    checked = output / "VerifiedAssignments.lean"
    checked.write_text(source)
    result = subprocess.run(
        ["lean", "+leanprover/lean4:v4.36.0", "-DwarningAsError=true", str(checked)],
        capture_output=True,
        text=True,
    )
    report = {
        "nodes": nodes,
        "vnodes_per_node": vnodes,
        "exit": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "checked_sha256": hashlib.sha256(checked.read_bytes()).hexdigest(),
        "python_sha256": hashlib.sha256(
            (root / "cassandra_tokens.py").read_bytes()
        ).hexdigest(),
        "model_sha256": hashlib.sha256(model.read_bytes()).hexdigest(),
    }
    (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print(result.stdout, end="")
    print(result.stderr, end="")
    if result.returncode or "sorryAx" in result.stdout:
        raise SystemExit(result.returncode or 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", type=int, required=True)
    parser.add_argument("--tokens-per-node", type=int, default=16)
    parser.add_argument("--output-directory", type=Path)
    args = parser.parse_args()
    if args.output_directory:
        verify(args.nodes, args.tokens_per_node, args.output_directory.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="cassandra-token-proof-") as directory:
            verify(args.nodes, args.tokens_per_node, Path(directory))


if __name__ == "__main__":
    main()
