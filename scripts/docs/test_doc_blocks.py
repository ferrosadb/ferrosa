#!/usr/bin/env python3
"""Tests for doc_blocks.py: each rule must reject a page that breaks it.

Run: python3 scripts/docs/test_doc_blocks.py
Every test starts from one good page, changes one thing, and expects the
checker to name the problem. Without these a checker that accepts everything
would look the same as a set of correct pages.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECKER = Path(__file__).with_name("doc_blocks.py")
SYSTEM = "macos" if sys.platform == "darwin" else "linux"
OTHER = "linux" if SYSTEM == "macos" else "macos"

PAGE = """= First page
:page-id: first

Some text for the reader.

[source,bash]
----
include::steps.sh[tag=greet]
----

.You should see
[.output]
----
include::expected/greet.txt[]
----

The shell keeps its settings.

[source,bash]
----
include::steps.sh[tag=again]
----
"""
STEPS = """#!/usr/bin/env bash
# Commands of the page.
# tag::greet[]
export NAME=you
echo "hello $NAME"
# end::greet[]

# tag::again[]
echo "again $NAME"
# end::again[]
"""
WORKFLOW = """name: docs
on: push
jobs:
  tutorials:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          python3 scripts/docs/doc_blocks.py run tutorials \\
            --platform linux --job tutorials --home "$RUNNER_TEMP/home"
"""


def block(tag: str, attributes: str = "", title: str = "") -> str:
    """A command block that shows one region."""
    heading = f".{title}\n" if title else ""
    return f"\n{heading}[source,bash{attributes}]\n----\ninclude::steps.sh[tag={tag}]\n----\n"


def region(tag: str, text: str) -> str:
    return f"\n# tag::{tag}[]\n{text}\n# end::{tag}[]\n"


class DocCase(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="doc-blocks-test-")
        self.addCleanup(folder.cleanup)
        self.repo = Path(folder.name).resolve()
        self.root = self.repo / "tutorials"
        self.page = self.root / "first" / "first.adoc"
        self.steps = self.root / "first" / "steps.sh"
        self.expected = self.root / "first" / "expected" / "greet.txt"
        self.workflow = self.repo / ".github" / "workflows" / "docs.yml"
        self.put(self.page, PAGE)
        self.put(self.steps, STEPS)
        self.put(self.expected, "hello you\n")
        self.put(self.workflow, WORKFLOW)
        self.lock()

    def assert_has(self, wanted: str, text: str) -> None:
        self.assertTrue(wanted in text, f"{wanted!r} is missing in:\n{text}")

    @staticmethod
    def put(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    @staticmethod
    def add(path: Path, text: str) -> None:
        path.write_text(path.read_text(encoding="utf-8") + text, encoding="utf-8")

    @staticmethod
    def swap(path: Path, old: str, new: str) -> None:
        text = path.read_text(encoding="utf-8")
        assert old in text, f"{old!r} is not in {path}"
        path.write_text(text.replace(old, new, 1), encoding="utf-8")

    def call(self, command: str, *options: str, **env: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(CHECKER), command, str(self.root), *options],
            text=True, capture_output=True, check=False, cwd=self.repo,
            env={**{k: v for k, v in os.environ.items() if k not in ("CI", "GITHUB_STEP_SUMMARY")}, **env},
        )

    def lock(self, *options: str) -> None:
        done = self.call("lock", *options)
        self.assertEqual(done.returncode, 0, done.stderr)

    def assert_good(self, *options: str) -> None:
        done = self.call("check", *options)
        self.assertEqual(done.returncode, 0, done.stderr)

    def assert_bad(self, message: str, *options: str) -> None:
        done = self.call("check", *options)
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assert_has(message, done.stderr)

    def run_pages(self, *options: str, platform: str = SYSTEM, **env: str) -> subprocess.CompletedProcess:
        home = self.repo / "home"
        shutil.rmtree(home, ignore_errors=True)
        return self.call("run", "--platform", platform, "--job", "tutorials", "--home", str(home), *options, **env)

    def assert_runs(self, *options: str, **env: str) -> str:
        done = self.run_pages(*options, **env)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        return done.stdout

    def assert_fails(self, message: str, *options: str) -> str:
        done = self.run_pages(*options)
        self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
        self.assert_has(message, done.stdout + done.stderr)
        return done.stdout


class CheckRules(DocCase):
    def test_good_page(self):
        self.assert_good()

    def test_typed_command(self):
        self.add(self.page, "\n[source,bash]\n----\necho typed\n----\n")
        self.assert_bad("the block holds typed text")

    def test_typed_output(self):
        self.swap(self.page, "include::expected/greet.txt[]", "hello you")
        self.assert_bad("the block holds typed text")

    def test_other_language_without_role(self):
        self.add(self.page, "\n[source,python]\n----\ninclude::files/a.py[]\n----\n")
        self.assert_bad("use [source,bash], [.output] or [source,LANGUAGE,role=file]")

    def test_whole_script_include(self):
        self.swap(self.page, "steps.sh[tag=greet]", "steps.sh[]")
        self.assert_bad("cannot include steps.sh[]")

    def test_literal_and_fenced_blocks(self):
        self.add(self.page, "\n....\necho typed\n....\n\n```bash\necho typed\n```\n")
        self.assert_bad(".... is not checked, so it may not be used")
        self.assert_bad("```bash is not checked, so it may not be used")

    def test_indented_code(self):
        self.add(self.page, "\n  echo typed\n")
        self.assert_bad("an indented line can be shown as code")

    def test_other_ways_to_show_code(self):
        for text in (
            ".Title\n  echo typed", "[%hardbreaks]\necho typed", "[verse]\necho typed", "[listing]\necho typed",
            "* item\n+\n  echo typed", "~~~~\necho typed\n~~~~", "====\necho typed\n====", "--\necho typed\n--",
            "pass:[<pre>echo typed</pre>]", "+++<pre>echo typed</pre>+++", "++++\n<pre>echo typed</pre>\n++++",
            "|===\nl| echo typed\n|===", "|===\n| a l| echo typed\n|===", '[cols="1l,1"]\n|===\n| echo typed\n|===',
            "|===\n|\n  echo typed\n|===", ":command: echo typed", "ifdef::x[]\necho typed\nendif::[]",
            "image::typed.png[]", "[source,bash]\n\necho typed", "!===\n! echo typed\n!===",
        ):
            with self.subTest(text=text):
                self.put(self.page, f"{PAGE}\n{text}\n")
                done = self.call("check")
                self.assertEqual(done.returncode, 1, text)

    def test_header_attributes(self):
        self.swap(self.page, ":page-id: first", ":page-id: first\n:source-language: bash")
        self.assert_bad("only :page-id: and :requires: may follow the title")

    def test_characters_that_asciidoc_changes(self):
        self.add(self.page, '\nUse `tool add name -- "$HOME/tool" --serve`.\n')
        self.assert_bad("AsciiDoc changes the characters of")
        self.swap(self.page, '`tool add name -- "$HOME/tool" --serve`', '`+tool add name -- "$HOME/tool" --serve+`')
        self.assert_good()

    def test_tables_lists_and_c_plus_plus_are_text(self):
        self.add(self.page, '\n[#here]\n=== More\n\n* C++ and `a`\n. two\n\n[cols="1,2",options="header"]\n|===\n| a | b\n\n'
                            "3+h| `[server]`\n| `one`\n| two\n|===\n\nterm:: text\n")
        self.assert_good()

    def test_files_beside_the_pages(self):
        self.put(self.root / "loose.adoc", "= Loose\n")
        self.assert_bad("only page folders and blocks.lock belong here")

    def test_second_page_in_a_folder(self):
        self.put(self.root / "first" / "more.adoc", "= More\n")
        self.assert_bad("more.adoc is not a page")

    def test_code_in_a_generated_file(self):
        self.put(self.root / "first" / "generate.sh", "true\n")
        self.put(self.root / "first" / "generated" / "table.adoc", "----\necho typed\n----\n")
        self.add(self.page, "\ninclude::generated/table.adoc[]\n")
        self.assert_bad("---- is not checked, so it may not be used")

    def test_code_without_delimiters(self):
        self.add(self.page, "\n[source,bash]\necho typed\n")
        self.assert_bad("a code block needs ---- lines")

    def test_unchecked_include(self):
        self.add(self.page, "\ninclude::other.adoc[]\n")
        self.assert_bad("only generated/*.adoc may be included")

    def test_missing_region(self):
        self.add(self.page, block("nowhere"))
        self.assert_bad("steps.sh has no region nowhere")

    def test_region_shown_twice(self):
        self.add(self.page, block("again"))
        self.assert_bad("region again is shown 2 times")

    def test_region_not_shown(self):
        self.add(self.steps, region("hidden", "echo hidden"))
        self.assert_bad("region hidden is not shown on the page")

    def test_different_order(self):
        self.swap(self.page, "tag=greet", "tag=later")
        self.swap(self.page, "tag=again", "tag=greet")
        self.swap(self.page, "tag=later", "tag=again")
        self.assert_bad("different order from steps.sh")

    def test_command_outside_region(self):
        self.add(self.steps, "echo hidden\n")
        self.assert_bad("command outside a tagged region: echo hidden")

    def test_region_not_closed_or_nested(self):
        self.swap(self.steps, "# end::greet[]", "")
        self.assert_bad("unexpected tag::again[]")

    def test_empty_region_and_bad_shell(self):
        self.add(self.steps, region("empty", "") + region("broken", "if true; then"))
        self.assert_bad("region empty is empty")
        self.assert_bad("region broken is not valid shell")

    def test_pasted_comment_and_prompt(self):
        self.swap(self.steps, 'echo "again $NAME"', 'echo "again $NAME" # note\n$ echo prompt')
        self.assert_bad("rejects a pasted comment")
        self.assert_bad("holds a shell prompt")

    def test_comment_inside_heredoc_is_text(self):
        self.swap(self.steps, 'echo "again $NAME"', "cat > a.toml <<'EOF'\n# a comment in the file\nEOF")
        self.assert_good()

    def test_output_without_command(self):
        self.swap(self.page, ".You should see", "Some words in between.\n\n.You should see")
        self.assert_bad("must come directly after the command")

    def test_output_with_no_real_line(self):
        self.put(self.expected, "...\n\n")
        self.assert_bad("the expected output holds no real line")

    def test_output_after_block_that_never_runs(self):
        self.swap(self.page, "[source,bash]", '.Needs a key\n[source,bash,role=not-run,reason="needs a key"]')
        self.assert_bad("output after the block greet is never compared")

    def test_only_block_needs_its_attributes(self):
        self.add(self.steps, region("mac", "sw_vers"))
        self.add(self.page, block("mac", ",role=only"))
        self.assert_bad("needs a title the reader can see")
        self.assert_bad("needs platform=linux or platform=macos, and tested-by=JOB")

    def test_not_run_needs_a_reason(self):
        self.add(self.steps, region("paid", "echo paid"))
        self.add(self.page, block("paid", ",role=not-run", "Needs a key"))
        self.assert_bad("role=not-run needs a reason")

    def test_unknown_attribute_role_and_number(self):
        self.swap(self.page, "[source,bash]", "[source,bash,role=optional,flaky=yes,timeout=soon]")
        self.assert_bad("unknown attribute flaky")
        self.assert_bad("unknown role or mix of roles: optional")
        self.assert_bad("timeout must be a whole number")

    def test_platform_without_only(self):
        self.swap(self.page, "[source,bash]", "[source,bash,platform=macos]")
        self.assert_bad("platform and tested-by belong to role=only")

    def test_tested_by_unknown_job(self):
        self.add(self.steps, region("mac", "sw_vers"))
        self.add(self.page, block("mac", ",role=only,platform=macos,tested-by=nowhere", "macOS only"))
        self.lock()
        self.assert_bad("tested-by=nowhere is not a job that runs this page")

    def test_tested_by_job_on_the_wrong_system(self):
        self.add(self.steps, region("mac", "sw_vers"))
        self.add(self.page, block("mac", ",role=only,platform=macos,tested-by=tutorials", "macOS only"))
        self.lock()
        self.assert_bad("tested-by=tutorials is not a job that runs this page on that system")

    def test_tested_by_external_job(self):
        self.add(self.steps, region("mac", "sw_vers"))
        self.add(self.page, block("mac", ",role=only,platform=macos,tested-by=elsewhere", "macOS only"))
        self.swap(self.root / "blocks.lock", '"external_jobs": []', '"external_jobs": ["elsewhere"]')
        self.lock()
        self.assert_good()

    def test_long_running_needs_a_terminal(self):
        self.swap(self.page, "[source,bash]", "[source,bash,role=long-running]")
        self.assert_bad("role=long-running needs terminal=NAME")

    def test_stop_must_tell_the_reader(self):
        self.swap(self.page, "keeps its settings.\n\n[source,bash]", "keeps.\n\n[source,bash,stops=second]")
        self.assert_bad("names a terminal with no running program")
        self.assert_bad("must tell the reader to press Ctrl+C")

    def test_answers_must_be_announced(self):
        self.swap(self.page, "[source,bash]", "[source,bash,answers=secret]")
        self.assert_bad("must say what the command asks for")

    def test_platform_blocks_share_the_text_above_them(self):
        only = ",role=only,platform=%s,tested-by=elsewhere,answers=secret"
        self.add(self.steps, region("mac", "true") + region("lin", "true"))
        self.add(self.page, "It asks for a word.\n\n" + block("mac", only % "macos", "macOS")
                 + "\n" + block("lin", only % "linux", "Linux"))
        self.swap(self.root / "blocks.lock", '"external_jobs": []', '"external_jobs": ["elsewhere"]')
        self.lock()
        self.assert_good()

    def test_page_folder_incomplete(self):
        self.put(self.root / "second" / "notes.txt", "x\n")
        self.assert_bad("second.adoc does not exist")
        self.assert_bad("second/steps.sh does not exist")

    def test_page_not_in_lock(self):
        self.put(self.root / "second" / "second.adoc", "= Second\n:page-id: second\n")
        self.put(self.root / "second" / "steps.sh", "# nothing yet\n")
        self.assert_bad("page second: locked None")

    def test_counts_changed(self):
        self.add(self.steps, region("more", "echo more"))
        self.add(self.page, block("more"))
        self.assert_bad("page first: locked")

    def test_wrong_page_id(self):
        self.swap(self.page, ":page-id: first", ":page-id: other")
        self.assert_bad(":page-id: must be first")

    def test_requires_unknown_page_and_itself(self):
        self.swap(self.page, ":page-id: first", ":page-id: first\n:requires: nowhere")
        self.assert_bad("requires the unknown page nowhere")
        self.swap(self.page, ":requires: nowhere", ":requires: first")
        self.assert_bad("pages require each other")

    def test_file_block_must_be_used(self):
        self.put(self.root / "first" / "files" / "a.toml", "a = 1\n")
        self.add(self.page, "\n[source,toml,role=file]\n----\ninclude::files/a.toml[]\n----\n")
        self.assert_bad("no later step that runs uses a.toml")

    def test_unused_files(self):
        self.put(self.root / "first" / "expected" / "old.txt", "old\n")
        self.put(self.root / "first" / "files" / "old.toml", "old\n")
        self.put(self.root / "first" / "generated" / "old.adoc", "old\n")
        for name in ("expected/old.txt", "files/old.toml", "generated/old.adoc"):
            self.assert_bad(name)

    def test_generated_needs_a_generator(self):
        self.put(self.root / "first" / "generated" / "table.adoc", "table\n")
        self.add(self.page, "\ninclude::generated/table.adoc[]\n")
        self.assert_bad("has no generate.sh or generate.py")

    def test_no_job_runs_the_page(self):
        self.swap(self.workflow, "--platform linux", "--page second --platform linux")
        self.assert_bad("no workflow job runs this page")

    def test_job_may_not_be_optional(self):
        self.swap(self.workflow, "    steps:", "    continue-on-error: true\n    steps:")
        self.assert_bad("may fail without failing the build")

    def test_job_that_hides_a_failure(self):
        for old, new in (
            ('/home"', '/home" || true'), ('/home"', '/home" ; true'), ('/home"', '/home" | cat'),
            ("    steps:", "    if: false\n    steps:"), ("    steps:", "    if: ${{ false }}\n    steps:"),
            ("          python3", "          set +e\n          python3"),
        ):
            with self.subTest(new=new):
                self.put(self.workflow, WORKFLOW)
                self.swap(self.workflow, old, new)
                self.assert_bad("may fail without failing the build")

    def test_tested_by_job_that_runs_another_page(self):
        self.add(self.steps, region("mac", "sw_vers"))
        self.add(self.page, block("mac", ",role=only,platform=macos,tested-by=apple", "macOS only"))
        self.put(self.root / "second" / "second.adoc", "= Second\n:page-id: second\n" + block("look"))
        self.put(self.root / "second" / "steps.sh", region("look", "true"))
        self.add(self.workflow, "  apple:\n    runs-on: macos-15\n    steps:\n"
                                "      - run: python3 scripts/docs/doc_blocks.py run tutorials --page second --platform macos\n")
        self.lock()
        self.assert_bad("tested-by=apple is not a job that runs this page")
        self.swap(self.root / "second" / "second.adoc", ":page-id: second", ":page-id: second\n:requires: first")
        self.assert_good()

    def test_commented_out_job(self):
        self.swap(self.workflow, "          python3", "          # python3")
        self.assert_bad("no workflow job runs this page")

    def test_home_folder_and_task_id(self):
        self.add(self.page, "\nSee /Users/" + "someone/a and t_" + "12ab34cd and /home/you and t_00000001.\n")
        self.assert_bad("a home folder; write /home/you")
        self.assert_bad("a real task id; write t_00000001")


class ReadmeRules(DocCase):
    LABELLED = "# Title\n\n<!-- step: first#greet -->\n```bash\nexport NAME=you\necho \"hello $NAME\"\n```\n"

    def setUp(self) -> None:
        super().setUp()
        self.readme = self.repo / "README.md"

    def test_labelled_block(self):
        self.put(self.readme, self.LABELLED + "\n<!-- output: first#greet.txt -->\n```text\nhello you\n```\n")
        self.assert_good("--readme", str(self.readme))

    def test_unlabelled_block(self):
        self.put(self.readme, "# Title\n\n```bash\necho hi\n```\n")
        self.assert_bad("put <!-- step: PAGE#NAME -->", "--readme", str(self.readme))

    def test_different_text(self):
        self.put(self.readme, self.LABELLED.replace("hello", "bye"))
        self.assert_bad("the block differs from first#greet", "--readme", str(self.readme))

    def test_other_ways_to_show_code(self):
        for text in ("    echo typed", "\techo typed", "<pre>echo typed</pre>", "> ```bash\n> echo typed\n> ```",
                     "- ```bash\n  echo typed\n  ```", "```mermaid\necho typed\n```"):
            with self.subTest(text=text):
                self.put(self.readme, f"# Title\n\nText.\n\n{text}\n")
                done = self.call("check", "--readme", str(self.readme))
                self.assertEqual(done.returncode, 1, text)
        self.put(self.readme, "# Title\n\n<pre>\n█▀▀ █▀▀\n  D A T A\n</pre>\n\n<p align=\"center\">\n    <img src=\"a.png\">\n</p>\n\n"
                              "- item\n\n    more of it\n\n```mermaid\nflowchart LR\n  a --> b\n```\n")
        self.assert_good("--readme", str(self.readme))

    def test_page_with_untested_commands(self):
        page = self.repo / "docs" / "other.md"
        self.put(page, "# Other\n\n```bash\necho hi\n```\n")
        self.assert_bad("--docs names a path that does not exist: nowhere", "--docs", "nowhere")
        self.assert_bad("has blocks that no test runs", "--docs", "docs")
        self.assert_bad("untested: locked {}, found {'docs/other.md': 1}", "--docs", "docs")
        self.swap(page, "# Other", "# Other\n\nOur tests do not run the commands on this page.")
        self.lock("--docs", "docs")
        self.assert_good("--docs", "docs")
        self.add(page, "\n```bash\necho more\n```\n")
        self.assert_bad("untested: locked", "--docs", "docs")

    def test_unknown_step(self):
        self.put(self.readme, self.LABELLED.replace("first#greet", "first#nowhere"))
        self.assert_bad("page first has no step nowhere", "--readme", str(self.readme))


class ReadmeAsPage(DocCase):
    def setUp(self) -> None:
        super().setUp()
        shutil.rmtree(self.root)
        self.readme = self.repo / "README.md"
        self.put(self.root / "steps.sh", STEPS)
        self.put(self.root / "expected" / "greet.txt", "hello you\n")
        self.put(self.readme, ReadmeRules.LABELLED.replace("first#", "readme#")
                 + "\n<!-- output: readme#greet.txt -->\n```text\nhello you\n```\n"
                 + "\n<!-- step: readme#again -->\n```bash\necho \"again $NAME\"\n```\n")
        self.options = ("--readme", str(self.readme))
        self.lock(*self.options)

    def test_good_and_runs(self):
        self.assert_good(*self.options)
        self.assert_has("| readme | 2 | 1 | 0 | 0 | passed |", self.assert_runs(*self.options))

    def test_text_differs(self):
        self.swap(self.readme, "again $NAME", "once more $NAME")
        self.assert_bad("the block differs from step again", *self.options)

    def test_title_must_be_visible(self):
        self.swap(self.readme, "<!-- step: readme#again -->",
                  f'<!-- step: readme#again role=only platform={OTHER} tested-by=tutorials title="One system only" -->')
        self.assert_bad("must show its title: One system only", *self.options)

    def test_text_before_a_block(self):
        self.swap(self.readme, "<!-- step: readme#again -->", "<!-- step: readme#again answers=secret -->")
        self.assert_bad("must say what the command asks for", *self.options)
        self.swap(self.readme, "<!-- step: readme#again answers", "It asks for a word.\nType yours.\n\n<!-- step: readme#again answers")
        self.lock(*self.options)
        self.assert_good(*self.options)


class RunRules(DocCase):
    def test_good_run_keeps_shell_state(self):
        out = self.assert_runs()
        self.assert_has("again you", out)
        self.assert_has("| first | 2 | 1 | 0 | 0 | passed |", out)

    def test_wrong_output(self):
        self.put(self.expected, "hello there\n")
        out = self.assert_fails("the output differs from greet.txt")
        self.assert_has("-hello there", out)
        self.assert_has("+hello you", out)
        self.assertNotIn("again you", out)

    def test_failing_command(self):
        self.swap(self.steps, 'echo "again $NAME"', "false")
        self.assert_fails("again ended with exit 1, not 0")

    def test_failure_in_the_middle(self):
        self.swap(self.steps, 'echo "again $NAME"', "false\ntrue")
        self.assert_fails("a command inside again failed: exit 1: false")

    def test_failure_at_the_start_of_a_pipe(self):
        self.swap(self.steps, 'echo "again $NAME"', "false | cat")
        self.assert_fails("again ended with exit 1, not 0")

    def test_expected_exit(self):
        self.swap(self.steps, 'echo "again $NAME"', "sh -c 'exit 3'")
        self.swap(self.page, "settings.\n\n[source,bash]", "settings.\n\n[source,bash,expect-exit=3]")
        self.assert_runs()
        self.swap(self.page, "expect-exit=3", "expect-exit=4")
        self.assert_fails("again ended with exit 3, not 4")

    def test_time_limit(self):
        self.swap(self.steps, 'echo "again $NAME"', "sleep 60")
        self.swap(self.page, "settings.\n\n[source,bash]", "settings.\n\n[source,bash,timeout=1]")
        self.assert_fails("again reached its time limit")

    def test_region_that_closes_the_shell(self):
        self.swap(self.steps, 'echo "again $NAME"', "exit 0")
        self.assert_fails("the region closed the shell")

    def test_other_platform_is_counted(self):
        self.add(self.steps, region("other", "false"))
        self.add(self.page, block("other", f",role=only,platform={OTHER},tested-by=tutorials", "One system"))
        out = self.assert_runs()
        self.assert_has("| first | 2 | 1 | 1 | 0 | passed |", out)
        self.assert_has(f"in another job: other (runs on {OTHER} in tutorials)", out)

    def test_block_that_never_runs_is_listed(self):
        self.add(self.steps, region("paid", "false"))
        self.add(self.page, block("paid", ',role=not-run,reason="needs a paid API key"', "Needs a key"))
        self.assert_has("not run: paid (needs a paid API key)", self.assert_runs())

    def test_version_that_differs_is_reported(self):
        self.swap(self.steps, 'echo "hello $NAME"', "echo tool 0.0.1")
        self.put(self.expected, "tool 9.9.9\n")
        self.assert_has("other version than on the page: greet.txt shows 9.9.9; the program printed 0.0.1", self.assert_runs())

    def test_left_out_line_with_a_problem(self):
        self.swap(self.steps, 'echo "hello $NAME"', "printf 'one\\nERROR: broken\\ntwo\\n'")
        self.put(self.expected, "one\n...\ntwo\n")
        self.assert_fails("leaves out lines that report a problem")
        self.swap(self.steps, "ERROR: broken", "a clause that catches an error")
        self.assert_runs()

    def test_changing_values(self):
        self.swap(self.steps, 'echo "hello $NAME"',
                  "echo id 11111111-2222-3333-4444-555555555555 t_12345678 v1.2.3-rc.1\n"
                  "echo at 2026-01-02T03:04:05Z in 1.5 ms from $HOME/x on 127.0.0.1:9042")
        self.put(self.expected, "id aaaaaaaa-2222-3333-4444-555555555555 t_00000001 v9.9.9\n"
                                "at 2020-01-01 00:00:00 in 20 ms from /home/you/x on 127.0.0.1:9042\n")
        self.assert_runs()
        self.swap(self.expected, "127.0.0.1:9042", "127.0.0.2:9042")
        self.assert_fails("the output differs")

    def test_left_out_lines(self):
        self.swap(self.steps, 'echo "hello $NAME"', "seq 1 9")
        self.put(self.expected, "1\n...\n5\n...\n9\n")
        self.assert_runs()
        self.put(self.expected, "1\n...\n5\n...\n4\n...\n9\n")
        self.assert_fails("the output differs")
        self.put(self.expected, "1\n...\n8\n")
        self.assert_fails("the output differs")

    def test_file_block_is_saved(self):
        self.put(self.root / "first" / "files" / "a.txt", "from a file\n")
        self.swap(self.page, "The shell keeps", "[source,text,role=file]\n----\ninclude::files/a.txt[]\n----\n\nThe shell")
        self.swap(self.steps, 'echo "again $NAME"', "cat a.txt")
        self.assert_has("from a file", self.assert_runs())

    def test_long_running_program(self):
        self.swap(self.steps, "# tag::again[]", region("serve", "sleep 300") + "\n# tag::again[]")
        self.swap(self.page, "The shell keeps its settings.",
                  "In a second terminal:\n" + block("serve", ",role=long-running,terminal=second")
                  + "\nPress Ctrl+C in the second terminal.")
        self.swap(self.page, "second terminal.\n\n[source,bash]", "second terminal.\n\n[source,bash,stops=second]")
        for start in (signal.default_int_handler, signal.SIG_IGN):  # in the foreground, in the background
            self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, start))
            self.assert_has("| first | 3 | 1 | 0 | 0 | passed |", self.assert_runs())

    def test_long_running_program_that_stops(self):
        self.swap(self.steps, "# tag::again[]", region("serve", "echo cannot start; false") + "\n# tag::again[]")
        self.swap(self.page, "The shell keeps its settings.",
                  "In a second terminal:\n" + block("serve", ",role=long-running,terminal=second"))
        self.swap(self.steps, 'echo "again $NAME"', "sleep 1")
        self.assert_has("cannot start", self.assert_fails("stopped by itself with exit 1"))

    def ask(self, answers: str) -> None:
        self.swap(self.steps, 'echo "again $NAME"', "read -r -s -p 'New password: ' a; echo; echo \"length ${#a}\"")
        self.swap(self.page, "keeps its settings.\n\n[source,bash]",
                  f"command asks for a password.\n\n[source,bash,answers={answers}]")

    def test_answers_are_typed_at_the_prompt(self):
        self.ask("secret")
        out = self.assert_runs()
        self.assert_has("New password:", out)
        self.assert_has("length 6", out)

    def test_password_is_typed_only_after_the_input_is_hidden(self):
        self.ask("secret")
        self.swap(self.steps, "read -r -s -p 'New password: ' a;",
                  "printf 'New password: '; sleep 1; read -r -s a;")
        self.assertNotIn("New password: secret", self.assert_runs())

    def test_failure_before_a_prompt(self):
        self.ask("secret")
        self.swap(self.steps, "read -r -s -p", "false\nread -r -s -p")
        self.assert_fails("a command inside again failed: exit 1: false")

    def test_answer_that_is_never_asked_for(self):
        self.ask("secret|extra")
        self.assert_fails("1 answer(s) were never asked for")

    def test_left_over_process_is_stopped(self):
        self.swap(self.steps, 'echo "again $NAME"', "sleep 301 & echo started $!")
        out = self.assert_runs()
        pid = int(out.split("\nstarted ")[1].split()[0])
        self.assert_has(f"stopping process {pid}", out)
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_required_page_runs_first(self):
        self.put(self.root / "alpha" / "alpha.adoc",
                 "= Alpha\n:page-id: alpha\n:requires: first\n" + block("look"))
        self.put(self.root / "alpha" / "steps.sh", region("look", "test -f made"))
        self.swap(self.steps, 'echo "again $NAME"', "touch made")
        out = self.assert_runs("--page", "alpha")
        self.assertLess(out.index("first#greet"), out.index("alpha#look"))

    def test_unknown_page(self):
        self.assert_fails("there is no page nowhere", "--page", "nowhere")

    def test_generated_table(self):
        self.put(self.root / "first" / "generate.sh", 'echo "|made by $NAME" > "$1/table.adoc"\n')
        self.put(self.root / "first" / "generated" / "table.adoc", "|made by you\n")
        self.add(self.page, "\ninclude::generated/table.adoc[]\n")
        self.assert_good()
        self.assert_runs()
        self.put(self.root / "first" / "generated" / "table.adoc", "|made by hand\n")
        self.assert_fails("generated/table.adoc does not match the program")


class RunEnvironment(DocCase):
    def test_home_must_be_empty_and_not_the_callers(self):
        self.put(self.repo / "used" / "file", "x")
        done = self.call("run", "--platform", SYSTEM, "--job", "j", "--home", str(self.repo / "used"))
        self.assert_has("--home must be empty or missing", done.stderr)
        done = self.call("run", "--platform", SYSTEM, "--job", "j", "--home", str(Path.home()))
        self.assert_has("--home is your own home folder", done.stderr)

    def test_real_home_only_in_ci(self):
        done = self.call("run", "--platform", SYSTEM, "--job", "j", "--real-home")
        self.assertNotEqual(done.returncode, 0)
        self.assert_has("only for a throwaway CI machine", done.stderr)

    def test_page_sees_a_clean_home_and_no_caller_settings(self):
        self.swap(self.steps, 'echo "again $NAME"', 'echo "home=$HOME secret=${CALLER_SECRET-none}"; pwd')
        out = self.assert_runs(CALLER_SECRET="visible")
        self.assert_has(f"home={self.repo / 'home'} secret=none", out)

    def test_prelude_serves_checkout_files(self):
        self.put(self.repo / "install.sh", "echo installed from the checkout\n")
        prelude = self.repo / "prelude"
        self.put(prelude, "# settings\nPLACE=${HOME}/x\nserve https://example.invalid/install.sh install.sh\n")
        self.swap(self.steps, 'echo "again $NAME"',
                  'curl -fsSL https://example.invalid/install.sh | bash -s -- --yes; echo "$PLACE"')
        out = self.assert_runs("--prelude", str(prelude))
        self.assert_has("installed from the checkout", out)
        self.assert_has(f"{self.repo / 'home'}/x", out)
        self.assert_has("from the checkout, not the web: https://example.invalid/install.sh", out)

    def test_prelude_file_never_used(self):
        self.put(self.repo / "install.sh", "true\n")
        self.put(self.repo / "prelude", "serve https://example.invalid/install.sh install.sh\n")
        self.assert_fails("the page never fetched https://example.invalid/install.sh",
                          "--prelude", str(self.repo / "prelude"))

    def test_transcript_and_ci_summary(self):
        summary = self.repo / "summary.md"
        self.assert_runs("--transcript", str(self.repo / "log.txt"), GITHUB_STEP_SUMMARY=str(summary))
        self.assert_has("| first | 2 | 1 | 0 | 0 | passed |", summary.read_text(encoding="utf-8"))
        self.assert_has("again you", (self.repo / "log.txt").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
