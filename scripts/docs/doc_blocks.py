#!/usr/bin/env python3
"""Check and run the commands shown in the AsciiDoc tutorials.

  doc_blocks.py check ROOT [--readme README.md] [--docs docs]   read only
  doc_blocks.py run ROOT --platform linux --job JOB --home DIR   run the pages
  doc_blocks.py lock ROOT                         rewrite ROOT/blocks.lock

ROOT holds one folder per page: NAME/NAME.adoc, NAME/steps.sh and the output
in NAME/expected/. A page never holds a command itself. It includes a tagged
region of steps.sh, so the text a reader copies is the text that runs here.

A repository with only a README uses a ROOT that holds steps.sh directly. The
first --readme is then the page, with the page id "readme".

Only the constructs that the reader below knows may be used on a page. Every
other one is an error, so a command cannot hide in a block that is not checked.

scripts/docs/README.md describes the page format. This file is copied without
changes into every repository that has tutorials; doc_blocks.sha256 pins it.
Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import pty
import pwd
import re
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import termios
import time
from dataclasses import dataclass, field
from pathlib import Path

PLATFORMS = ("linux", "macos")
README_ID = "readme"
LOCK_NAME = "blocks.lock"
DEFAULT_TIMEOUT = 300.0
STOP_TIMEOUT = 30.0
KNOWN_BLOCK_KEYS = {
    "role", "platform", "tested-by", "reason", "expect-exit", "timeout", "terminal", "stops",
    "answers",
}
SHELL_LANGUAGES = {"bash", "sh", "shell", "zsh", "console"}


@dataclass
class Block:
    """One block of a page. kind: command, output or file."""

    kind: str
    where: str
    name: str = ""
    language: str = ""
    title: str = ""
    attrs: dict = field(default_factory=dict)
    prose_before: str = ""
    follows_command: bool = False
    text: str = ""

    @property
    def roles(self) -> set:
        return set(self.attrs.get("role", "").split())

    @property
    def not_run(self) -> bool:
        return "not-run" in self.roles

    @property
    def long_running(self) -> bool:
        return "long-running" in self.roles

    def runs_on(self, platform: str) -> bool:
        return not self.not_run and self.attrs.get("platform", platform) == platform


@dataclass
class Page:
    name: str
    folder: Path
    source: Path
    title: str = ""
    requires: list = field(default_factory=list)
    blocks: list = field(default_factory=list)
    generated: list = field(default_factory=list)
    regions: dict = field(default_factory=dict)
    errors: list = field(default_factory=list)

    def commands(self) -> list:
        return [b for b in self.blocks if b.kind == "command"]


# --------------------------------------------------------------------------
# Reading steps.sh
# --------------------------------------------------------------------------

TAG_LINE = re.compile(r"^# (tag|end)::([a-z0-9][a-z0-9-]*)\[\]$")
HEREDOC = re.compile(r"(?<!<)<<(?!<)-?\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1")


def outside_heredocs(lines: list) -> list:
    """Return the (index, line) pairs that are shell code, not heredoc text."""
    code, end = [], None
    for index, line in enumerate(lines):
        if end is not None:
            if line.strip() == end:
                end = None
            continue
        code.append((index, line))
        found = HEREDOC.search(line)
        if found:
            end = found.group(2)
    return code


def read_regions(path: Path) -> tuple:
    """Return (regions in file order, errors) for a steps.sh file."""
    regions, errors, current = {}, [], None
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        where = f"{path}:{number}"
        found = TAG_LINE.match(line)
        if found is None:
            if current is not None:
                regions[current].append(line)
            elif line.strip() and not line.startswith("#"):
                errors.append(f"{where}: command outside a tagged region: {line.strip()}")
            continue
        kind, tag = found.groups()
        if kind == "tag" and current is None and tag not in regions:
            current = tag
            regions[tag] = []
        elif kind == "end" and current == tag:
            current = None
        else:
            errors.append(f"{where}: unexpected {kind}::{tag}[] (nested, repeated or not open)")
    if current is not None:
        errors.append(f"{path}: region {current} is never closed")
    return {tag: "\n".join(body) for tag, body in regions.items()}, errors


def region_errors(path: Path, tag: str, text: str) -> list:
    """Things that go wrong when a reader pastes this region."""
    where = f"{path}: region {tag}"
    if not text.strip():
        return [f"{where} is empty"]
    errors = []
    for _, line in outside_heredocs(text.splitlines()):
        if re.search(r"(^|\s)#(\s|$)", line):
            errors.append(f"{where} holds a comment; zsh, the macOS shell, rejects a pasted comment")
        if re.match(r"\s*[$%] ", line):
            errors.append(f"{where} holds a shell prompt: {line.strip()}")
    parsed = subprocess.run(["bash", "-n"], input=text, text=True, capture_output=True, check=False)
    if parsed.returncode != 0:
        errors.append(f"{where} is not valid shell: {parsed.stderr.strip()}")
    return errors


# --------------------------------------------------------------------------
# Reading pages
# --------------------------------------------------------------------------

ATTRIBUTE = re.compile(r'\s*(?:([\w-]+)\s*=\s*)?("[^"]*"|[^,]*)(?:,|$)')
INCLUDE = re.compile(r"^include::([^\[\]]+)\[([^\]]*)\]$")


def parse_attributes(text: str) -> tuple:
    """Split the inside of [source,bash,role=only] into (positional, named)."""
    positional, named, at = [], {}, 0
    while at < len(text):
        found = ATTRIBUTE.match(text, at)
        if found is None or found.end() == at:
            break
        key, value = found.group(1), found.group(2).strip().strip('"')
        if key:
            named[key] = value
        elif value:
            positional.append(value)
        at = found.end()
    return positional, named


# What may stand outside a code block. A line that matches none of these, and is
# not plain text, is an error.
ANCHOR = re.compile(r"\[#[\w-]+\]|\[\[[\w-]+\]\]")
BLOCK_ATTRIBUTES = re.compile(r"\[(?:source,|\.output\]).*")
TABLE_ATTRIBUTES = re.compile(r'\[cols="[\d,]+"(?:,options="header")?\]')
# Block delimiters, block macros such as image:: and ifdef::, and document attributes.
OTHER_BLOCK = re.compile(r"(?:={4,}|\*{4,}|_{4,}|\+{4,}|~{4,}|\.{4,}|:{4,}|--|\+|'{3,}|<{3,}|`{3,}.*|[!,:]===.*|[a-z][\w-]*::\S*\[.*|:!?[\w-]+!?:.*|\[.*\])")
INLINE_HTML = re.compile(r"\+\+\+|(?<!\w)\+\+\S.*\+\+|pass:|stem:|latexmath:|asciimath:|\$\$|<(?:pre|code)\b")
# A table cell with a style, such as l| for literal text. h| is a heading.
CELL_STYLE = re.compile(r"(?:^|\s)[\d.+*<>^]*[a-gi-z]\|")
INLINE_CODE = re.compile(r"`([^`+](?:[^`]*[^`+])?)`")
CHANGED_BY_ASCIIDOC = re.compile(r"\w -- |\.\.\.|[-=]>|<[-=]|\((?:C|R|TM)\)")


def text_errors(line: str, in_table: bool) -> list:
    """What is wrong with one line of text, a table line included."""
    errors = []
    if line[:1] in (" ", "\t"):
        errors.append("an indented line can be shown as code but is not checked")
    if INLINE_HTML.search(line):
        errors.append("text that AsciiDoc passes on unchanged is not checked")
    if in_table and CELL_STYLE.search(line):
        errors.append("a table cell with a style can be shown as code but is not checked")
    for code in INLINE_CODE.findall(line):
        if CHANGED_BY_ASCIIDOC.search(code):
            errors.append(f"AsciiDoc changes the characters of `{code}`; write `+{code}+`")
    return errors


class AsciidocReader:
    """Reads the blocks of one page. Anything it does not know is an error."""

    def __init__(self, page: Page):
        self.page = page
        self.lines = page.source.read_text(encoding="utf-8").splitlines()
        self.at = 0
        self.title = ""
        self.attributes = None
        self.prose = []
        self.after_command = False
        self.in_table = False

    def error(self, message: str) -> None:
        self.page.errors.append(f"{self.page.source}:{self.at + 1}: {message}")

    def read(self) -> None:
        self.header()
        while self.at < len(self.lines):
            self.line(self.lines[self.at])
            self.at += 1
        if self.in_table:
            self.error("the table is never closed")

    def header(self) -> None:
        if not self.lines or not self.lines[0].startswith("= "):
            self.error("the page must start with '= Title'")
            return
        self.page.title = self.lines[0][2:].strip()
        page_id = None
        while self.at < len(self.lines) and self.lines[self.at].strip():
            found = re.match(r"^:([\w-]+):\s*(.*)$", self.lines[self.at])
            if found and found.group(1) == "page-id":
                page_id = found.group(2).strip()
            if found and found.group(1) == "requires":
                self.page.requires = [p.strip() for p in found.group(2).split(",") if p.strip()]
            if self.at and (found is None or found.group(1) not in ("page-id", "requires")):
                self.error("only :page-id: and :requires: may follow the title")
            self.at += 1
        if page_id != self.page.name:
            self.error(f":page-id: must be {self.page.name}, the folder name; it is {page_id}")

    def line(self, line: str) -> None:
        text = line.rstrip()
        if re.fullmatch(r"/{4,}", text):
            self.skip_to(text)
        elif text.startswith("//") or not text:
            return
        elif text == "|===":
            self.in_table = not self.in_table
            self.paragraph("")
        elif self.in_table:
            self.paragraph(line)
        elif re.fullmatch(r"-{4,}", text):
            self.listing(text)
        elif BLOCK_ATTRIBUTES.fullmatch(text) and text.endswith("]"):
            self.attributes = text[1:-1]
        elif ANCHOR.fullmatch(text) or TABLE_ATTRIBUTES.fullmatch(text):
            return
        elif re.match(r"^\.[^\s.]", text):
            self.title = text[1:]
        elif text.startswith("include::"):
            self.top_level_include(text)
        elif OTHER_BLOCK.fullmatch(text):
            self.other_block(text)
        else:
            self.paragraph(line)

    def other_block(self, text: str) -> None:
        self.error(f"{text} is not checked, so it may not be used; use a ---- block")
        if re.match(r"`{3}|[=*_+~.]{4}|--$", text):
            self.skip_to(text[:3] if text.startswith("```") else text)
        self.reset()

    def skip_to(self, end: str) -> None:
        while self.at + 1 < len(self.lines):
            self.at += 1
            if self.lines[self.at].rstrip() == end:
                return
        self.error(f"block {end} is never closed")

    def reset(self) -> None:
        self.title, self.attributes = "", None

    def paragraph(self, line: str) -> None:
        if self.attributes is not None:
            self.error("a code block needs ---- lines around it")
        for message in text_errors(line, self.in_table):
            self.error(message)
        self.prose.append(line.strip())
        self.after_command = False
        self.reset()

    def top_level_include(self, text: str) -> None:
        found = INCLUDE.match(text)
        if found is None or not re.fullmatch(r"generated/[\w.-]+\.adoc", found.group(1)):
            self.error(f"only generated/*.adoc may be included outside a block: {text}")
        elif not (self.page.folder / found.group(1)).is_file():
            self.error(f"{found.group(1)} does not exist")
        else:
            self.page.generated.append(Path(found.group(1)).name)
            self.page.errors += generated_errors(self.page.folder / found.group(1))
        self.after_command = False
        self.reset()

    def listing(self, delimiter: str) -> None:
        start = self.at
        self.skip_to(delimiter)
        body = [line for line in self.lines[start + 1 : self.at] if line.strip()]
        positional, named = parse_attributes(self.attributes or "")
        block = Block("", f"{self.page.source}:{start + 1}", title=self.title, attrs=named)
        block.prose_before = " ".join(self.prose) or self.shared_prose(block)
        block.follows_command = self.after_command
        self.classify(block, positional, body)
        self.page.blocks.append(block)
        self.after_command = block.kind == "command"
        self.prose = []
        self.reset()

    def shared_prose(self, block: Block) -> str:
        """Blocks for each platform, one after the other, share the text above the first."""
        previous = self.page.blocks[-1] if self.page.blocks else None
        if previous is None or not all(b.attrs.get("role") == "only" for b in (previous, block)):
            return ""
        return previous.prose_before

    def classify(self, block: Block, positional: list, body: list) -> None:
        found = INCLUDE.match(body[0]) if len(body) == 1 else None
        if found is None:
            self.page.errors.append(
                f"{block.where}: the block holds typed text; it must be one include:: line"
            )
            block.kind = "invalid"
            return
        target, option = found.groups()
        block.language = positional[1] if len(positional) > 1 else ""
        if positional == [".output"]:
            block.kind, wanted = "output", r"expected/([\w.-]+)"
        elif block.roles == {"file"}:
            block.kind, wanted = "file", r"files/([\w.-]+)"
        elif positional == ["source", "bash"]:
            block.kind, wanted = "command", r"steps\.sh"
        else:
            self.page.errors.append(
                f"{block.where}: use [source,bash], [.output] or [source,LANGUAGE,role=file]"
            )
            block.kind = "invalid"
            return
        self.resolve(block, re.fullmatch(wanted, target), target, option)

    def resolve(self, block: Block, found, target: str, option: str) -> None:
        tag = re.fullmatch(r"tag=([a-z0-9-]+)", option)
        valid = tag if block.kind == "command" else not option
        if found is None or not valid:
            self.page.errors.append(f"{block.where}: a {block.kind} block cannot include {target}[{option}]")
            block.kind = "invalid"
            return
        block.name = tag.group(1) if block.kind == "command" else found.group(1)
        load_block(self.page, block)


def generated_errors(path: Path) -> list:
    """A generated file holds headings, text and tables, and no code block."""
    errors, in_table = [], False
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        text = line.rstrip()
        if text == "|===":
            in_table = not in_table
        elif TABLE_ATTRIBUTES.fullmatch(text) or ANCHOR.fullmatch(text):
            continue
        elif not in_table and (re.fullmatch(r"-{4,}", text) or OTHER_BLOCK.fullmatch(text)):
            errors.append(f"{path}:{number}: {text} is not checked, so it may not be used")
        else:
            errors += [f"{path}:{number}: {message}" for message in text_errors(line, in_table)]
    return errors


def load_block(page: Page, block: Block) -> None:
    """Attach the text a block shows, or record why it cannot be shown."""
    if block.kind == "command":
        if block.name not in page.regions:
            page.errors.append(f"{block.where}: steps.sh has no region {block.name}")
            return
        block.text = page.regions[block.name]
        return
    path = page.folder / ("expected" if block.kind == "output" else "files") / block.name
    if not path.is_file():
        page.errors.append(f"{block.where}: {path} does not exist")
        return
    block.text = path.read_text(encoding="utf-8")


MARKER = re.compile(r"^<!-- (step|output|file): ([a-z0-9-]+)#([\w.-]+)((?: [\w-]+=(?:\"[^\"]*\"|\S+))*) -->$")


MARKDOWN_FENCE = re.compile(r"^(\s*)(`{3,}|~{3,})\s*([\w-]*)")
MARKDOWN_HTML = re.compile(r"<(?:pre|xmp|textarea|listing|plaintext)\b", re.IGNORECASE)
MARKDOWN_LIST = re.compile(r"\s*(?:[-*+]|\d+[.)]) ")
DIAGRAM = re.compile(
    r"\s*(?:%%.*|flowchart|graph|sequenceDiagram|classDiagram|stateDiagram(?:-v2)?|erDiagram|gantt|pie|timeline|mindmap)\b"
)


def is_diagram(language: str, text: str) -> bool:
    return language == "mermaid" and DIAGRAM.match(text) is not None


def is_drawing(lines: list) -> bool:
    """True for a <pre> block that holds a logo: no two letters or digits stand together."""
    text, end, _ = "\n".join(lines).partition("</pre>")
    return bool(end) and not re.search(r"[A-Za-z0-9]{2}|[$`]", text.replace("<pre>", "", 1))


def markdown_text_errors(path: Path, lines: list, outside: list) -> list:
    """Code that is shown without a fence, or in a fence that the reader does not see."""
    errors, in_list, in_html = [], False, False
    for at in outside:
        line, where = lines[at], f"{path}:{at + 1}"
        if re.search(r"`{3}|~{3}", line):
            errors.append(f"{where}: a code block must start on a line of its own, outside a quote or a list mark")
        if MARKDOWN_HTML.search(line) and not is_drawing(lines[at:]):
            errors.append(f"{where}: code in HTML is not checked; use a ``` block")
        if re.match(r"(?: {4}|\t| {1,3}\t)\s*\S", line) and not in_list and not in_html:
            errors.append(f"{where}: an indented line is shown as code but is not checked")
        if line.strip():
            in_list = MARKDOWN_LIST.match(line) is not None or (in_list and line[:1] in (" ", "\t"))
        in_html = bool(line.strip()) and (in_html or re.match(r" {0,3}</?[a-z]", line) is not None)
    return errors


def read_markdown(path: Path) -> tuple:
    """Return ([(marker or None, language, text, where, lines above)], errors)."""
    lines, found, errors, at = path.read_text(encoding="utf-8").splitlines(), [], [], 0
    text_from, outside = 0, []
    while at < len(lines):
        opening = MARKDOWN_FENCE.match(lines[at])
        if opening is None:
            outside.append(at)
            at += 1
            continue
        indent, fence, language = opening.groups()
        end = next((i for i in range(at + 1, len(lines)) if lines[i].strip() == fence), None)
        if end is None:
            errors.append(f"{path}:{at + 1}: code block is never closed")
            break
        marker = MARKER.match(lines[at - 1].strip()) if at else None
        above = [x.strip() for x in lines[text_from : max(at - 1, text_from)] if x.strip()]
        body = [line[len(indent) :] if line.startswith(indent) else line for line in lines[at + 1 : end]]
        found.append((marker, language, "\n".join(body), f"{path}:{at + 1}", above))
        at = text_from = end + 1
    return found, errors + markdown_text_errors(path, lines, outside)


def readme_page(root: Path, readme: Path) -> Page:
    """Build a page from a README whose blocks are labelled with comments."""
    page = Page(README_ID, root, readme, title=readme.name)
    page.regions, page.errors = read_regions(root / "steps.sh")
    kinds = {"step": "command", "output": "output", "file": "file"}
    blocks, errors = read_markdown(readme)
    page.errors += errors
    previous = ""
    for marker, language, text, where, above in blocks:
        if marker is None or marker.group(2) != README_ID:
            if not is_diagram(language, text):
                page.errors.append(f"{where}: put <!-- step: {README_ID}#NAME --> on the line above the block")
            previous = ""
            continue
        block = Block(kinds[marker.group(1)], where, marker.group(3), language)
        block.attrs = dict(word.split("=", 1) for word in shlex.split(marker.group(4)))
        block.title = block.attrs.pop("title", "")
        block.prose_before = " ".join(above)
        if block.title and (not above or block.title not in above[-1]):
            page.errors.append(f"{where}: the line above the block must show its title: {block.title}")
        block.follows_command = previous == "command"
        load_block(page, block)
        if text.rstrip("\n") != block.text.rstrip("\n"):
            page.errors.append(f"{where}: the block differs from {marker.group(1)} {block.name}")
        page.blocks.append(block)
        previous = block.kind
    return page


def load_pages(root: Path, readmes: list) -> tuple:
    """Return (pages by name, README files that only repeat steps, errors)."""
    if (root / "steps.sh").is_file():
        if not readmes:
            return {}, [], [f"{root} holds steps.sh itself, so --readme must name its page"]
        return {README_ID: readme_page(root, readmes[0])}, readmes[1:], []
    pages = {}
    errors = [f"{p}: only page folders and {LOCK_NAME} belong here" for p in sorted(root.iterdir())
              if p.is_file() and p.name != LOCK_NAME]
    for folder in sorted(p for p in root.iterdir() if p.is_dir()):
        page = Page(folder.name, folder, folder / f"{folder.name}.adoc")
        missing = [p for p in (page.source, folder / "steps.sh") if not p.is_file()]
        if missing:
            errors += [f"{p} does not exist" for p in missing]
            continue
        page.regions, page.errors = read_regions(folder / "steps.sh")
        page.errors += [f"{p} is not a page; only {page.source.name} is" for p in sorted(folder.rglob("*.adoc"))
                        if p != page.source and p.parent != folder / "generated"]
        AsciidocReader(page).read()
        pages[page.name] = page
    if not pages:
        errors.append(f"{root} holds no page")
    return pages, readmes, errors


# --------------------------------------------------------------------------
# Checks
# --------------------------------------------------------------------------


def check_command_block(block: Block, terminals: set) -> list:
    errors, attrs = [], block.attrs
    roles, only = block.roles, "only" in block.roles
    unknown = sorted(set(attrs) - KNOWN_BLOCK_KEYS)
    if unknown:
        errors.append(f"unknown attribute {', '.join(unknown)}")
    if roles - {"only", "not-run", "long-running"} or {"only", "not-run"} <= roles:
        errors.append(f"unknown role or mix of roles: {attrs['role']}")
    if (only or block.not_run) and not block.title:
        errors.append("an only or not-run block needs a title the reader can see")
    if only and (attrs.get("platform") not in PLATFORMS or not attrs.get("tested-by")):
        errors.append("role=only needs platform=linux or platform=macos, and tested-by=JOB")
    if not only and ("platform" in attrs or "tested-by" in attrs):
        errors.append("platform and tested-by belong to role=only")
    if block.not_run and not attrs.get("reason"):
        errors.append("role=not-run needs a reason")
    if block.long_running and "terminal" not in attrs:
        errors.append("role=long-running needs terminal=NAME, a second terminal for the reader")
    if "stops" in attrs:
        if attrs["stops"] not in terminals:
            errors.append(f"stops={attrs['stops']} names a terminal with no running program")
        if "Ctrl" not in block.prose_before:
            errors.append("the text before a stops= block must tell the reader to press Ctrl+C")
    if "answers" in attrs and not re.search(r"\b(asks?|types?)\b", block.prose_before, re.IGNORECASE):
        errors.append("the text before an answers= block must say what the command asks for")
    for key in ("expect-exit", "timeout"):
        if key in attrs and not re.fullmatch(r"[1-9]\d*", attrs[key]):
            errors.append(f"{key} must be a whole number above 0")
    return [f"{block.where}: {message}" for message in errors]


def check_output_block(block: Block, previous) -> list:
    errors = []
    if previous is None or previous.kind != "command" or not block.follows_command:
        errors.append("an output block must come directly after the command that prints it")
    elif previous.not_run or previous.long_running:
        errors.append(f"output after the block {previous.name} is never compared")
    if all(line.strip() in ("", "...") for line in block.text.splitlines()):
        errors.append("the expected output holds no real line")
    return [f"{block.where}: {message}" for message in errors]


def check_blocks(page: Page) -> list:
    errors, previous, terminals = [], None, set()
    for index, block in enumerate(page.blocks):
        if block.kind == "command":
            errors += check_command_block(block, terminals)
            if block.long_running:
                terminals.add(block.attrs.get("terminal"))
        elif block.kind == "output":
            errors += check_output_block(block, previous)
        elif block.kind == "file":
            later = [b for b in page.blocks[index + 1 :] if b.kind == "command" and not b.not_run]
            if not any(block.name in b.text for b in later):
                errors.append(f"{block.where}: no later step that runs uses {block.name}")
        previous = block
    return errors


def check_steps(page: Page) -> list:
    """The page must use every region once, in the order of steps.sh."""
    errors, steps = [], page.folder / "steps.sh"
    used = [b.name for b in page.commands()]
    for tag, text in page.regions.items():
        errors += region_errors(steps, tag, text)
        if tag not in used:
            errors.append(f"{steps}: region {tag} is not shown on the page")
    for tag in sorted({t for t in used if used.count(t) > 1}):
        errors.append(f"{page.source}: region {tag} is shown {used.count(tag)} times")
    in_page = [t for t in used if t in page.regions]
    if len(set(in_page)) == len(in_page) and in_page != [t for t in page.regions if t in in_page]:
        errors.append(f"{page.source}: the page shows the regions in a different order from steps.sh")
    return errors


def check_unused_files(page: Page) -> list:
    errors = []
    for folder, kind in (("expected", "output"), ("files", "file")):
        used = {b.name for b in page.blocks if b.kind == kind}
        present = {p.name for p in (page.folder / folder).glob("*")}
        errors += [f"{page.folder / folder / n} is not shown on the page" for n in sorted(present - used)]
    present = {p.name for p in (page.folder / "generated").glob("*")}
    errors += [
        f"{page.folder / 'generated' / n} is not included by the page"
        for n in sorted(present - set(page.generated))
    ]
    if page.generated and generator(page) is None:
        errors.append(f"{page.folder} includes generated/ files but has no generate.sh or generate.py")
    return errors


def generator(page: Page):
    return next((p for n in ("generate.sh", "generate.py") if (p := page.folder / n).is_file()), None)


def counts(page: Page) -> dict:
    commands = page.commands()
    return {
        "total": len(commands),
        "linux": sum(b.runs_on("linux") for b in commands),
        "macos": sum(b.runs_on("macos") for b in commands),
        "not_run": sum(b.not_run for b in commands),
        "outputs": sum(b.kind == "output" for b in page.blocks),
    }


def read_lock(root: Path) -> dict:
    path = root / LOCK_NAME
    if not path.is_file():
        return {"external_jobs": [], "pages": {}, "untested": {}}
    return {"untested": {}, **json.loads(path.read_text(encoding="utf-8"))}


def check_lock(root: Path, pages: dict) -> list:
    path, errors = root / LOCK_NAME, []
    if not path.is_file():
        return [f"{path} does not exist; run: doc_blocks.py lock {root}"]
    locked = read_lock(root)["pages"]
    for name in sorted(set(locked) | set(pages)):
        now = counts(pages[name]) if name in pages else None
        if locked.get(name) != now:
            errors.append(f"{path}: page {name}: locked {locked.get(name)}, found {now}")
    return errors


def workflow_jobs(folder: Path) -> dict:
    """Return the text of each job, by job id, over all workflow files."""
    jobs = {}
    for path in sorted([*folder.glob("*.yml"), *folder.glob("*.yaml")]):
        inside, current = False, None
        for line in path.read_text(encoding="utf-8").splitlines():
            if re.match(r"^\S", line) and not line.startswith("#"):
                inside, current = line.startswith("jobs:"), None
            found = re.match(r"^  ([A-Za-z_][\w-]*):\s*(#.*)?$", line) if inside else None
            if found:
                current = found.group(1)
                jobs.setdefault(current, "")
            if current and not line.lstrip().startswith("#"):
                jobs[current] += line + "\n"
    return {name: text.replace("\\\n", " ") for name, text in jobs.items()}


RUN_COMMAND = "doc_blocks.py run"


def job_weakness(text: str) -> str:
    """Why a job that runs or checks pages can end green although a page fails."""
    if "continue-on-error" in text:
        return "continue-on-error"
    if re.search(r"\bif:\s*(?:\$\{\{\s*)?['\"]?false\b", text):
        return "if: false"
    if re.search(r"\bset \+e\b", text):
        return "set +e"
    for line in text.splitlines():
        after = line.partition("doc_blocks.py")[2]
        if re.search(r"[|;&]", re.sub(r"\$\{\{.*?\}\}", "", after)):
            return "something follows the command on its line"
    return ""


def pages_of_job(text: str, pages: dict) -> set:
    """The pages that a job runs, with the pages that these require."""
    wanted = set()
    for line in text.splitlines():
        if RUN_COMMAND in line:
            named = re.findall(r"--page[ =]([\w-]+)", line)
            wanted |= set(named) & set(pages) if named else set(pages)
    return set(run_order(pages, sorted(wanted)))


def check_jobs(root: Path, pages: dict, jobs: dict) -> list:
    """Every page runs in a job, and every tested-by names a job that runs that page."""
    if check_requires(pages):
        return []  # reported by check_requires; the order of the pages is unknown
    errors, external = [], set(read_lock(root)["external_jobs"])
    for name, text in jobs.items():
        weakness = job_weakness(text) if "doc_blocks.py" in text else ""
        if weakness:
            errors.append(f"job {name} runs the pages but may fail without failing the build ({weakness})")
    runs = {name: pages_of_job(text, pages) for name, text in jobs.items()}
    covered = set().union(*runs.values())
    errors += [f"{pages[n].source}: no workflow job runs this page" for n in sorted(set(pages) - covered)]
    for page in pages.values():
        for block in page.commands():
            job = block.attrs.get("tested-by")
            if job is None or job in external:
                continue
            word = {"macos": "macos", "linux": "linux|ubuntu"}.get(block.attrs.get("platform"), "")
            if page.name not in runs.get(job, set()) or not re.search(word, jobs[job]):
                errors.append(f"{block.where}: tested-by={job} is not a job that runs this page on that system")
    return errors


def check_requires(pages: dict) -> list:
    errors = []
    for page in pages.values():
        errors += [f"{page.source}: requires the unknown page {n}" for n in page.requires if n not in pages]
    if not errors:
        try:
            run_order(pages, list(pages))
        except ValueError as problem:
            errors.append(str(problem))
    return errors


def run_order(pages: dict, wanted: list) -> list:
    """List the wanted pages, each after the pages it requires, each once."""
    ordered = []

    def visit(name: str, above: tuple) -> None:
        if name in above:
            raise ValueError(f"pages require each other: {' -> '.join((*above, name))}")
        for needed in pages[name].requires:
            visit(needed, (*above, name))
        if name not in ordered:
            ordered.append(name)

    for name in wanted:
        visit(name, ())
    return ordered


def copy_errors(blocks: list, pages: dict) -> list:
    """Each block must repeat a step, output or file of a page."""
    errors = []
    kinds = {"step": "command", "output": "output", "file": "file"}
    for marker, language, text, where, _ in blocks:
        if is_diagram(language, text):
            continue
        if marker is None:
            errors.append(f"{where}: put <!-- step: PAGE#NAME --> on the line above the block")
            continue
        kind, page_name, name, _ = marker.groups()
        source = next(
            (b for b in getattr(pages.get(page_name), "blocks", []) if (b.kind, b.name) == (kinds[kind], name)),
            None,
        )
        if source is None:
            errors.append(f"{where}: page {page_name} has no {kind} {name}")
        elif source.not_run:
            errors.append(f"{where}: {kind} {name} is never run, so it cannot be shown here")
        elif source.text.rstrip("\n") != text.rstrip("\n"):
            errors.append(f"{where}: the block differs from {page_name}#{name}")
    return errors


def check_copies(readmes: list, pages: dict) -> list:
    """Blocks in a README must repeat a step, output or file of a page."""
    errors = []
    for readme in readmes:
        blocks, problems = read_markdown(readme)
        errors += problems + copy_errors(blocks, pages)
    return errors


UNTESTED_NOTE = "Our tests do not run the commands on this page."


def markdown_docs(paths: list) -> list:
    """The Markdown files to look at; a folder stands for the files directly in it."""
    missing = [str(path) for path in paths if not path.exists()]
    if missing:
        sys.exit(f"--docs names a path that does not exist: {', '.join(missing)}")
    return [f for path in paths for f in (sorted(path.glob("*.md")) if path.is_dir() else [path])]


def untested_blocks(paths: list) -> dict:
    """How many blocks each Markdown page shows that no test runs."""
    found = {}
    for path in markdown_docs(paths):
        blocks, _ = read_markdown(path)
        number = sum(marker is None and not is_diagram(language, text) for marker, language, text, _, _ in blocks)
        if number:
            found[path.as_posix()] = number
    return found


def check_docs(root: Path, paths: list, pages: dict) -> list:
    """A page with commands that nothing runs says so, and the lock file lists it."""
    errors, untested = [], untested_blocks(paths)
    for path in markdown_docs(paths):
        blocks, problems = read_markdown(path)
        errors += problems + copy_errors([b for b in blocks if b[0] is not None], pages)
        if path.as_posix() in untested and UNTESTED_NOTE not in path.read_text(encoding="utf-8"):
            errors.append(f"{path}: has blocks that no test runs; label them, or tell the reader: {UNTESTED_NOTE}")
    if untested != read_lock(root)["untested"]:
        errors.append(f"{root / LOCK_NAME}: untested: locked {read_lock(root)['untested']}, found {untested}")
    return errors


SAMPLE_HOME = re.compile(r"/(?:Users|home)/(?!you\b)[\w.-]+")
INTERNAL_ID = re.compile(r"\bt_(?!0{7}[0-9a-f]\b)[0-9a-f]{8}\b")


def check_private_text(files: list) -> list:
    """Refuse ids and paths that do not belong in public text."""
    errors = []
    for path in files:
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if SAMPLE_HOME.search(line):
                errors.append(f"{path}:{number}: a home folder; write /home/you")
            if INTERNAL_ID.search(line):
                errors.append(f"{path}:{number}: a real task id; write t_00000001")
    return errors


def public_files(root: Path, readmes: list) -> list:
    return sorted(p for p in root.rglob("*") if p.is_file() and p.name != LOCK_NAME) + readmes


def check(root: Path, readmes: list, docs: list, workflows: Path) -> list:
    pages, copies, errors = load_pages(root, readmes)
    for page in pages.values():
        errors += page.errors + check_steps(page) + check_blocks(page) + check_unused_files(page)
    errors += check_requires(pages) + check_lock(root, pages) + check_copies(copies, pages)
    errors += check_docs(root, docs, pages) + check_jobs(root, pages, workflow_jobs(workflows))
    return errors + check_private_text(public_files(root, readmes) + markdown_docs(docs))


def write_lock(root: Path, readmes: list, docs: list) -> None:
    pages, _, errors = load_pages(root, readmes)
    if errors:
        raise SystemExit("\n".join(errors))
    lock = {
        "external_jobs": sorted(read_lock(root)["external_jobs"]),
        "pages": {name: counts(page) for name, page in sorted(pages.items())},
        "untested": untested_blocks(docs),
    }
    (root / LOCK_NAME).write_text(json.dumps(lock, indent=2) + "\n", encoding="utf-8")


# --------------------------------------------------------------------------
# Comparing output
# --------------------------------------------------------------------------

CHANGING_VALUES = [
    (re.compile(r"\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b"), "<uuid>"),
    (re.compile(r"\bt_[0-9a-f]{8}\b"), "<task-id>"),
    (
        re.compile(r"\b\d{4}-\d\d-\d\d[T ]\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:\s?(?:Z|UTC)|[+-]\d\d:?\d\d)?"),
        "<time>",
    ),
    (re.compile(r"(?<![\d.])v?\d+\.\d+\.\d+(?!\d|\.\d)(?:[-+][0-9A-Za-z][0-9A-Za-z._+-]*)?"), "<version>"),
    (re.compile(r"(?<![\w.])\d+(?:\.\d+)?\s?(?:ns|us|\u00b5s|ms|s|secs?|seconds?|mins?|minutes?)\b"), "<duration>"),
]
COLOUR = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


def comparable(text: str, home: str = "") -> list:
    """Replace the values that change on every run, on both sides alike."""
    text = COLOUR.sub("", text).replace("\r\n", "\n")
    homes = {"/home/you", "/Users/you"}
    if home:
        homes |= {home, os.path.realpath(home)}
    for path in sorted(homes, key=len, reverse=True):
        text = text.replace(path, "<home>")
    for pattern, name in CHANGING_VALUES:
        text = pattern.sub(name, text)
    lines = [line.rstrip() for line in text.split("\n")]
    while lines and not lines[-1]:
        lines.pop()
    return lines


def output_matches(expected: list, actual: list) -> bool:
    """Compare line by line. A '...' line stands for any number of lines."""
    parts, part = [], []
    for line in expected:
        if line.strip() == "...":
            parts.append(part)
            part = []
        else:
            part.append(line)
    parts.append(part)
    if len(parts) == 1:
        return expected == actual
    first, *middle, last = parts
    if len(first) + len(last) > len(actual) or actual[: len(first)] != first:
        return False
    end = len(actual) - len(last)
    if actual[end:] != last:
        return False
    at = len(first)
    for part in middle:
        while at + len(part) <= end and actual[at : at + len(part)] != part:
            at += 1
        if at + len(part) > end:
            return False
        at += len(part)
    return True


PROBLEM_LINE = re.compile(r"\b(?:ERROR|FATAL)\b|\bpanicked at\b|Traceback \(|^\s*(?:[Ee]rror|[Ff]atal)[: ]")


def hidden_problems(expected: list, actual: list) -> list:
    """Lines that report a problem and that the page does not show."""
    return [line for line in actual if PROBLEM_LINE.search(line) and line not in expected]


VERSION = CHANGING_VALUES[3][0]


def version_drift(expected: str, actual: str) -> str:
    """The versions that a page shows and the program does not print, or the other way round."""
    shown, printed = set(VERSION.findall(expected)), set(VERSION.findall(COLOUR.sub("", actual)))
    if not shown or shown == printed:
        return ""
    return f"shows {', '.join(sorted(shown - printed)) or 'no other version'}; the program printed {', '.join(sorted(printed - shown)) or 'nothing else'}"


def output_diff(expected: list, actual: list) -> str:
    return "\n".join(difflib.unified_diff(expected, actual, "expected", "actual", lineterm=""))


# --------------------------------------------------------------------------
# Running
# --------------------------------------------------------------------------


class PageFailed(Exception):
    """A block did not do what the page says."""


# pipefail and the ERR trap find a failure in the middle of a region. The trap
# runs again for the line that pastes the region, which is in no file: skip that.
CATCH_FAILURES = (
    "set -o pipefail; trap 'case ${{BASH_SOURCE:-}} in "
    "?*) printf \"exit %s: %s\\n\" \"$?\" \"$BASH_COMMAND\" >>{file} ;; esac' ERR"
)


class Terminal:
    """One bash process that is fed regions, as a reader pastes them."""

    def __init__(self, name: str, folder: Path, home: Path, env: dict):
        self.name, self.folder, self.count, self.running = name, folder, 0, ""
        self.failures, self.received = folder / f"{name}.failures", b""
        self.process = subprocess.Popen(
            ["bash", "--noprofile", "--norc", "-s"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            cwd=home, env=env, start_new_session=True,
        )
        # The INT trap lets this shell outlive a Ctrl+C, as a reader's does.
        self.write(f"trap : INT; {CATCH_FAILURES.format(file=self.failures)}\n")

    def write(self, text: str) -> None:
        self.process.stdin.write(text.encode())
        self.process.stdin.flush()

    def failed_commands(self) -> list:
        """Commands that failed inside the last region."""
        return self.failures.read_text(encoding="utf-8").splitlines()

    def start(self, region: str, answers: str = "") -> Path:
        """Paste a region. Return the file that receives its output."""
        self.count += 1
        script = self.folder / f"{self.name}-{self.count}.sh"
        output = script.with_suffix(".out")
        script.write_text(region + "\n", encoding="utf-8")
        self.failures.write_text("", encoding="utf-8")
        paste = f". {shlex.quote(str(script))}"
        if answers:
            words = [sys.executable, "-I", str(Path(__file__).resolve()), "answer", str(script), str(self.failures),
                     *answers.split("|")]
            paste = " ".join(shlex.quote(word) for word in words)
        self.write(f"{paste} >{shlex.quote(str(output))} 2>&1 </dev/null; printf 'DONE %s\\n' \"$?\"\n")
        return output

    def finish(self, timeout: float):
        """Wait for the region. Return its exit code, or None at the time limit."""
        deadline = time.monotonic() + timeout
        while True:
            left = deadline - time.monotonic()
            ready = select.select([self.process.stdout], [], [], max(left, 0))[0]
            if not ready:
                return None
            piece = os.read(self.process.stdout.fileno(), 4096)
            if not piece:
                raise PageFailed(f"the region closed the shell (exit {self.process.wait()})")
            self.received += piece
            found = re.search(rb"DONE (\d+)\n", self.received)
            if found:
                self.running, self.received = "", b""
                return int(found.group(1))

    def interrupt(self) -> None:
        """Press Ctrl+C and wait for the program in the foreground to end."""
        deadline = time.monotonic() + STOP_TIMEOUT
        while len(group_members(self.process.pid)) < 2 and time.monotonic() < deadline:
            time.sleep(0.05)  # the shell has not started the program yet
        os.killpg(self.process.pid, signal.SIGINT)
        if self.finish(STOP_TIMEOUT) is None:
            raise PageFailed(f"{self.running} did not stop {STOP_TIMEOUT:.0f} s after Ctrl+C")


def wait_until_hidden(screen: int) -> None:
    """A program shows its password prompt first and hides the input after that."""
    deadline = time.monotonic() + STOP_TIMEOUT
    while termios.tcgetattr(screen)[3] & termios.ECHO:
        if time.monotonic() > deadline:
            sys.exit("the program asks for a password but shows what is typed")
        time.sleep(0.01)


def answer_prompts(script: str, failures: str, answers: list) -> int:
    """Run a script in a terminal of its own and type an answer at each prompt."""
    pid, screen = pty.fork()
    if pid == 0:
        start = f"{CATCH_FAILURES.format(file=failures)}; . {shlex.quote(script)}"
        os.execvp("bash", ["bash", "--noprofile", "--norc", "-c", start])
    shown, left = b"", list(answers)
    while True:
        try:
            piece = os.read(screen, 4096)
        except OSError:  # Linux reports the closed terminal as an error
            piece = b""
        if not piece:
            break
        os.write(1, piece)
        shown = (shown + piece).rpartition(b"\n")[2]
        if left and re.search(rb"[:?\]>]\s*$", shown):
            if re.search(rb"pass(word|phrase)", shown, re.IGNORECASE):
                wait_until_hidden(screen)
            os.write(screen, left.pop(0).encode() + b"\n")
            shown = b""
    code = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
    if left:
        os.write(1, f"{len(left)} answer(s) were never asked for\n".encode())
        return 1
    return code


def group_members(group: int) -> list:
    """The processes that belong to a terminal: (pid, command)."""
    listed = subprocess.run(["ps", "-axo", "pid=,pgid=,stat=,command="], text=True, capture_output=True, check=True)
    rows = [line.split(None, 3) for line in listed.stdout.splitlines()]
    return [(int(r[0]), r[3]) for r in rows if len(r) == 4 and int(r[1]) == group and "Z" not in r[2]]


def wait_until_gone(group: int, seconds: float) -> list:
    deadline = time.monotonic() + seconds
    while (left := group_members(group)) and time.monotonic() < deadline:
        time.sleep(0.2)
    return left


def close_terminal(terminal: Terminal) -> list:
    """Stop what the terminal started, by process id. Return what survived."""
    problems = []
    if terminal.running:
        try:
            terminal.interrupt()
        except PageFailed as problem:
            problems.append(str(problem))
    terminal.process.stdin.close()
    for pid, command in wait_until_gone(terminal.process.pid, 1):
        print(f"stopping process {pid} left by the page: {command}")
        os.kill(pid, signal.SIGTERM)
    for pid, command in wait_until_gone(terminal.process.pid, 10):
        problems.append(f"process {pid} did not stop: {command}")
        os.kill(pid, signal.SIGKILL)
    terminal.process.wait(timeout=STOP_TIMEOUT)
    return problems


CURL_WRAPPER = """#!/bin/sh
# Serves files of this checkout in place of their published address.
for argument do
  shift
  case "$argument" in
{cases}
  esac
  set -- "$@" "$argument"
done
exec {curl} "$@"
"""


@dataclass
class Prelude:
    """Environment for a checkout run. The reader never sees it."""

    env: dict = field(default_factory=dict)
    served: dict = field(default_factory=dict)

    @staticmethod
    def read(path: Path, home: Path) -> "Prelude":
        prelude = Prelude()
        for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            line = raw.strip().replace("${HOME}", str(home))
            serve = re.fullmatch(r"serve (\S+) (.+)", line)
            setting = re.fullmatch(r"([A-Za-z_]\w*)=(.*)", line)
            if serve:
                target = (path.parent / serve.group(2)).resolve()
                if not target.is_file():
                    raise SystemExit(f"{path}:{number}: {target} does not exist")
                prelude.served[serve.group(1)] = target
            elif setting:
                prelude.env[setting.group(1)] = setting.group(2)
            elif line and not line.startswith("#"):
                raise SystemExit(f"{path}:{number}: expected NAME=value or serve URL FILE")
        return prelude

    def install_wrapper(self, folder: Path) -> Path:
        cases = []
        for url, target in self.served.items():
            log = f"printf '%s\\n' {shlex.quote(url)} >>{shlex.quote(str(folder / 'served.log'))}"
            cases.append(f"    {shlex.quote(url)}) argument={shlex.quote(target.as_uri())}; {log} ;;")
        curl = shutil.which("curl")
        if curl is None:
            raise SystemExit("curl is not installed")
        wrapper = folder / "bin" / "curl"
        wrapper.parent.mkdir()
        wrapper.write_text(CURL_WRAPPER.format(cases="\n".join(cases), curl=shlex.quote(curl)), encoding="utf-8")
        wrapper.chmod(0o755)
        return wrapper.parent


@dataclass
class Result:
    """What happened to the blocks of one page."""

    page: str
    ran: list = field(default_factory=list)
    outputs: int = 0
    generated: int = 0
    elsewhere: list = field(default_factory=list)
    not_run: list = field(default_factory=list)
    versions: list = field(default_factory=list)
    failure: str = ""

    def row(self) -> str:
        cells = [self.page, len(self.ran), self.outputs + self.generated, len(self.elsewhere), len(self.not_run),
                 "FAILED" if self.failure else "passed"]
        return "| " + " | ".join(str(c) for c in cells) + " |"


class Runner:
    def __init__(self, options, pages: dict, home: Path, env: dict, folder: Path):
        self.platform, self.pages, self.home = options.platform, pages, home
        self.env, self.folder = env, folder
        self.terminals, self.results, self.log = {}, [], []

    def say(self, text: str) -> None:
        print(text, flush=True)
        self.log.append(text)

    def terminal(self, page: str, name: str) -> Terminal:
        key = f"{page}.{name}"
        if key not in self.terminals:
            self.terminals[key] = Terminal(key, self.folder, self.home, self.env)
        return self.terminals[key]

    def run_page(self, page: Page) -> bool:
        result = Result(page.name)
        self.results.append(result)
        output = None
        try:
            for block in page.blocks:
                if block.kind == "command":
                    output = self.run_command(page, block, result)
                elif block.kind == "output" and output is not None:
                    self.compare(block, output, result)
                elif block.kind == "file":
                    shutil.copy(page.folder / "files" / block.name, self.home / block.name)
                    self.say(f"--- saved {block.name}, as the page tells the reader to")
                self.check_long_running()
            self.compare_generated(page, result)
        except PageFailed as problem:
            result.failure = str(problem)
            self.say(f"FAILED: {problem}")
        return not result.failure

    def run_command(self, page: Page, block: Block, result: Result):
        """Run one block. Return its output, or None when it runs elsewhere."""
        if block.not_run:
            result.not_run.append(f"{block.name} ({block.attrs['reason']})")
            return None
        if not block.runs_on(self.platform):
            result.elsewhere.append(f"{block.name} (runs on {block.attrs['platform']} in {block.attrs['tested-by']})")
            return None
        self.say(f"\n--- {page.name}#{block.name}\n{block.text}")
        if "stops" in block.attrs:
            self.terminal(page.name, block.attrs["stops"]).interrupt()
        terminal = self.terminal(page.name, block.attrs.get("terminal", "main"))
        if terminal.running:
            raise PageFailed(f"{block.where}: {terminal.running} is still running in that terminal")
        path = terminal.start(block.text, block.attrs.get("answers", ""))
        if block.long_running:
            terminal.running = f"{page.name}#{block.name}"
            result.ran.append(block.name)
            return None
        code = terminal.finish(float(block.attrs.get("timeout", DEFAULT_TIMEOUT)))
        output = path.read_text(encoding="utf-8", errors="replace")
        self.say(f"{output.rstrip()}\n--- exit {code}")
        self.check_exit(block, terminal, code)
        result.ran.append(block.name)
        return output

    def check_exit(self, block: Block, terminal: Terminal, code) -> None:
        wanted = int(block.attrs.get("expect-exit", 0))
        if code is None:
            raise PageFailed(f"{block.where}: {block.name} reached its time limit")
        if code != wanted:
            raise PageFailed(f"{block.where}: {block.name} ended with exit {code}, not {wanted}")
        failures = terminal.failed_commands()
        if len(failures) > (1 if wanted else 0):
            raise PageFailed(f"{block.where}: a command inside {block.name} failed: {'; '.join(failures)}")

    def check_long_running(self) -> None:
        for terminal in self.terminals.values():
            if not terminal.running:
                continue
            name, code = terminal.running, terminal.finish(0)
            if code is not None:
                output = (self.folder / f"{terminal.name}-{terminal.count}.out").read_text(errors="replace")
                raise PageFailed(f"{name} stopped by itself with exit {code}:\n{output}")

    def compare(self, block: Block, output: str, result: Result) -> None:
        home = str(self.home)
        expected, actual = comparable(block.text), comparable(output, home)
        if not output_matches(expected, actual):
            raise PageFailed(f"{block.where}: the output differs from {block.name}\n{output_diff(expected, actual)}")
        problems = hidden_problems(expected, actual)
        if problems:
            raise PageFailed(f"{block.where}: {block.name} leaves out lines that report a problem:\n" + "\n".join(problems))
        drift = version_drift(block.text, output)
        if drift:
            result.versions.append(f"{block.name} {drift}")
        result.outputs += 1

    def compare_generated(self, page: Page, result: Result) -> None:
        script = generator(page)
        if script is None:
            return
        folder = self.folder / f"{page.name}-generated"
        folder.mkdir()
        program = "bash" if script.suffix == ".sh" else "python3"
        terminal = self.terminal(page.name, "main")
        path = terminal.start(f"{program} {shlex.quote(str(script.resolve()))} {shlex.quote(str(folder))}")
        code = terminal.finish(DEFAULT_TIMEOUT)
        self.say(f"\n--- {page.name}: {script.name}\n{path.read_text(errors='replace').rstrip()}\n--- exit {code}")
        if code != 0:
            raise PageFailed(f"{script} ended with exit {code}")
        written = {p.name for p in folder.iterdir()}
        if written != set(page.generated):
            raise PageFailed(f"{script} wrote {sorted(written)}; the page includes {sorted(page.generated)}")
        for name in sorted(written):
            committed = (page.folder / "generated" / name).read_text(encoding="utf-8").splitlines()
            fresh = (folder / name).read_text(encoding="utf-8").splitlines()
            if committed != fresh:
                raise PageFailed(f"generated/{name} does not match the program\n{output_diff(committed, fresh)}")
            result.generated += 1

    def close(self) -> list:
        return [problem for terminal in self.terminals.values() for problem in close_terminal(terminal)]


def summary(runner: Runner, options, served: list, problems: list) -> str:
    lines = [f"### Documentation blocks: {options.job} ({options.platform})", "",
             "| page | blocks run | outputs compared | blocks run in another job | blocks not run | result |",
             "| --- | --- | --- | --- | --- | --- |"]
    lines += [result.row() for result in runner.results]
    lines.append("")
    for result in runner.results:
        lines += [f"- {result.page}: in another job: {item}" for item in result.elsewhere]
        lines += [f"- {result.page}: not run: {item}" for item in result.not_run]
        lines += [f"- {result.page}: other version than on the page: {item}" for item in result.versions]
        if result.failure:
            lines.append(f"- {result.page}: FAILED: {result.failure.splitlines()[0]}")
    lines += [f"- from the checkout, not the web: {url}" for url in served]
    lines += [f"- PROBLEM: {problem}" for problem in problems]
    return "\n".join(lines) + "\n"


def prepare_home(options) -> Path:
    """Return the home folder to use. Never the caller's own, except in CI."""
    real = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
    if options.real_home:
        if os.environ.get("CI") != "true":
            raise SystemExit("--real-home changes your own account; it is only for a throwaway CI machine")
        return real
    if options.home is None:
        raise SystemExit("--home DIR is required")
    home = Path(options.home).resolve()
    if home == real:
        raise SystemExit(f"--home is your own home folder: {home}")
    if home.exists() and any(home.iterdir()):
        raise SystemExit(f"--home must be empty or missing: {home}")
    home.mkdir(parents=True, exist_ok=True)
    return home


def clean_environment(home: Path) -> dict:
    """A new user's environment: no settings and no programs of the caller."""
    keep = ("USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "SHELL", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
    env = {name: os.environ[name] for name in keep if name in os.environ}
    real = pwd.getpwuid(os.getuid()).pw_dir
    path = [p for p in os.environ["PATH"].split(":") if p and not p.startswith(real + "/")]
    return {**env, "HOME": str(home), "PATH": ":".join(path), "TERM": "dumb"}


def run(options) -> int:
    root, readmes = Path(options.root), [Path(p) for p in options.readme]
    pages, _, errors = load_pages(root, readmes)
    errors += [e for page in pages.values() for e in page.errors + check_blocks(page)]
    errors += check_requires(pages)
    errors += [f"there is no page {name}" for name in options.page if name not in pages]
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    home = prepare_home(options)
    env = clean_environment(home)
    with tempfile.TemporaryDirectory(prefix="doc-blocks-") as temporary:
        folder = Path(temporary).resolve()
        prelude = Prelude.read(Path(options.prelude), home) if options.prelude else Prelude()
        env.update(prelude.env)
        if prelude.served:
            env["PATH"] = f"{prelude.install_wrapper(folder)}:{env['PATH']}"
        runner = Runner(options, pages, home, env, folder)
        for name, value in prelude.env.items():
            runner.say(f"prelude: {name}={value}")
        order = run_order(pages, options.page or list(pages))
        passed = False
        try:
            passed = all(runner.run_page(pages[name]) for name in order)
        finally:
            problems = runner.close()
        log = folder / "served.log"
        served = sorted(set(log.read_text().splitlines())) if log.is_file() else []
        if passed:
            problems += [f"the page never fetched {url}" for url in prelude.served if url not in served]
    report(runner, summary(runner, options, served, problems), options.transcript)
    return 0 if passed and not problems else 1


def report(runner: Runner, text: str, transcript) -> None:
    runner.say("\n" + text)
    if transcript:
        Path(transcript).write_text("\n".join(runner.log) + "\n", encoding="utf-8")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
            stream.write(text)


def find_workflows(root: Path) -> Path:
    for folder in (root.resolve(), *root.resolve().parents):
        if (folder / ".github" / "workflows").is_dir():
            return folder / ".github" / "workflows"
    raise SystemExit(f"no .github/workflows folder above {root}; use --workflows")


def parse_options(arguments: list):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "run", "lock"):
        command = commands.add_parser(name)
        command.add_argument("root", help="folder with the pages")
        command.add_argument("--readme", action="append", default=[], help="README to check; may repeat")
        if name in ("check", "lock"):
            command.add_argument("--docs", action="append", default=[],
                                 help="other Markdown page, or a folder of them; may repeat")
        if name == "check":
            command.add_argument("--workflows", help="workflow folder (default: the one of this repository)")
        if name == "run":
            command.add_argument("--page", action="append", default=[], help="page to run; may repeat")
            command.add_argument("--platform", choices=PLATFORMS, required=True)
            command.add_argument("--job", required=True, help="name of the CI job, for the summary")
            command.add_argument("--home", help="empty folder that becomes HOME")
            command.add_argument("--real-home", action="store_true", help="use the real HOME; CI only")
            command.add_argument("--prelude", help="settings for testing a checkout")
            command.add_argument("--transcript", help="also write the full log to this file")
    return parser.parse_args(arguments)


def main(arguments: list) -> int:
    if arguments[:1] == ["answer"]:  # called by Terminal.start, not by people
        return answer_prompts(arguments[1], arguments[2], arguments[3:])
    # A job in the background starts with Ctrl+C ignored, and so would the pages.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    options = parse_options(arguments)
    root, readmes = Path(options.root), [Path(p) for p in options.readme]
    if not root.is_dir():
        raise SystemExit(f"{root} is not a folder")
    if options.command == "run":
        return run(options)
    if options.command == "lock":
        write_lock(root, readmes, [Path(p) for p in options.docs])
        return 0
    errors = check(root, readmes, [Path(p) for p in options.docs], Path(options.workflows) if options.workflows else find_workflows(root))
    if errors:
        print("\n".join(errors), file=sys.stderr)
        print(f"{len(errors)} problem(s) in the documentation", file=sys.stderr)
        return 1
    print("documentation blocks: check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
