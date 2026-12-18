#!/usr/bin/env python3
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

"""
Inject `image: ${FERROSA_NIGHTLY_IMAGE:-ferrosa-nightly:latest}` above the
existing `build:` block for every Ferrosa node service in Docker Compose files.
Keeps the `build` block as a local fallback when the env var is unset.

Mutating, but only the repo's Compose files named on the command line, rewritten
in place. It takes no data directory and never touches node data.
"""
import re, sys

NODE_PATTERNS = [
    r'^  node\d+:\s*$',
    r'^  dc\d+-node\d+:\s*$',
]

def is_node_service(line):
    return any(re.match(p, line) for p in NODE_PATTERNS)

def process(text):
    lines = text.splitlines(keepends=True)
    out = []
    i = 0
    while i < len(lines):
        line = lines[i]
        out.append(line)
        if is_node_service(line):
            # Next non-blank line should be the build block at 4-space indent
            j = i + 1
            while j < len(lines) and lines[j].strip() == '':
                out.append(lines[j])
                j += 1
            if j < len(lines) and lines[j].strip() == 'build:':
                indent = '    '
                out.append(f'{indent}image: ${{FERROSA_NIGHTLY_IMAGE:-ferrosa-nightly:latest}}\n')
                # copy remaining lines as-is
                out.extend(lines[j:])
                return ''.join(out)
        i += 1
    return ''.join(out)

if __name__ == '__main__':
    for path in sys.argv[1:]:
        with open(path) as f:
            text = f.read()
        new_text = process(text)
        with open(path, 'w') as f:
            f.write(new_text)
        print(f'updated {path}')
