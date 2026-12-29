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
"""Write the tables of the reference page: generate.py OUTPUT_FOLDER

settings.adoc comes from settings.txt, checked against the source of this
checkout. commands.adoc comes from commands.txt, checked against the --help of
the ferrosa-ctl on PATH.
"""

import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def without_tests(path: Path) -> str:
    text = path.read_text(encoding="utf-8")
    return text.split("\n#[cfg(test)]\nmod ", 1)[0]


def check_setting(variable: str, key: str, file: str, needle: str) -> None:
    source = without_tests(ROOT / file)
    if needle not in source:
        sys.exit(f"settings.txt: {variable}: {file} no longer contains {needle}")
    if key == "-":
        return
    section, name = key.split(".")
    everything = "".join(without_tests(ROOT / f) for f in key_files())
    if f'"{name}"' not in everything or f'"{section}"' not in everything:
        sys.exit(f"settings.txt: {variable}: the server does not read {key}")


def key_files() -> tuple:
    return ("ferrosa/src/main.rs", "ferrosa/src/listener_tls.rs", "ferrosa/src/log_rotation.rs")


def setting_rows() -> list:
    """The lines of settings.txt as (heading,) or (variable, key, default, text)."""
    rows = []
    pending = None
    for line in (HERE / "settings.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith("== "):
            rows.append((line[3:],))
        elif pending and line.startswith("  "):
            rows.append((*pending, line.strip()))
            pending = None
        elif line and not line.startswith("#"):
            variable, key, default, file, needle = line.split(" | ")
            check_setting(variable, key, file, needle)
            pending = (variable, key, default)
    return rows


def settings_table() -> str:
    out = []
    for row in setting_rows():
        if len(row) == 1:
            out += ["|===", ""] if out else []
            out += [f"=== {row[0]}", "", '[cols="3,2,3",options="header"]', "|===",
                    "| Setting | Default | What it does"]
            continue
        variable, key, default, text = row
        names = f"`+{variable}+`" if key == "-" else f"`+{key}+` +\n`+{variable}+`"
        out += ["", f"| {names}", f"| {default}", f"| {text}"]
    return "\n".join([*out, "|===", ""])


def ctl_commands(*command: str) -> list:
    """The commands that --help lists, with those of each group in its place."""
    shown = subprocess.run(["ferrosa-ctl", *command, "--help"], check=True, capture_output=True, text=True)
    section = shown.stdout.split("\nCommands:\n", 1)
    if len(section) == 1:
        return [" ".join(command)]
    names = (line.split()[0] for line in section[1].split("\n\n", 1)[0].splitlines())
    return [full for name in names if name != "help" for full in ctl_commands(*command, name)]


def commands_table() -> str:
    lines = (HERE / "commands.txt").read_text(encoding="utf-8").splitlines()
    out, listed = [], []
    for line in lines:
        if line.startswith("== "):
            out += ["|===", ""] if out else []
            out += [f"=== {line[3:]}", "", '[cols="1,2"]', "|==="]
        elif line and not line.startswith("#"):
            name, text = line.split(" | ")
            listed.append(name)
            out += ["", f"| `{name}`", f"| {text}"]
    real = ctl_commands()
    if sorted(listed) != sorted(real):
        sys.exit(f"commands.txt and ferrosa-ctl differ: {sorted(set(listed) ^ set(real))}")
    return "\n".join([*out, "|===", ""])


def main() -> None:
    target = Path(sys.argv[1])
    (target / "settings.adoc").write_text(settings_table(), encoding="utf-8")
    (target / "commands.adoc").write_text(commands_table(), encoding="utf-8")


main()
