# Tested documentation pages

`doc_blocks.py` checks and runs the commands shown in the AsciiDoc pages. A
page never contains a command. It includes a region of `steps.sh`, so the text
a reader copies is the text that CI ran. The output shown under a command comes
from a file that is compared with the real output.

The checker needs Python 3 and nothing else. The same files are used,
unchanged, in every repository that has such pages. `doc_blocks.sha256` pins
them. Change them in `ferrosadb/ferrosa` first, then copy them.

## Files of a page

| File | Holds |
| --- | --- |
| `docs/tutorials/NAME/NAME.adoc` | the page |
| `docs/tutorials/NAME/steps.sh` | every command, in page order |
| `docs/tutorials/NAME/expected/*.txt` | every output shown |
| `docs/tutorials/NAME/files/*` | config or sample files shown |
| `docs/tutorials/NAME/generate.sh` or `.py` | writes the tables in `generated/` into the folder given as its first argument |
| `docs/tutorials/NAME/generated/*.adoc` | tables made from the real program |
| `docs/tutorials/blocks.lock` | how many blocks each page has and where they run |

## Page format

The page starts with its title and its id, which is the folder name:

    = Install the program
    :page-id: getting-started
    :requires: other-page

`:requires:` is optional. The checker runs that page first, in the same home.

A command is one tagged region of `steps.sh`:

    [source,bash]
    ----
    include::steps.sh[tag=install]
    ----

`steps.sh` holds a shebang, comments and regions, and nothing else:

    # tag::install[]
    curl -fsSL https://example.com/install.sh | bash
    # end::install[]

Each page runs in one shell, so `cd` and `export` last to the end of the page.
A new page starts a new shell, as a reader's new terminal does. A failure
anywhere in a region fails the page. A region cannot hold `#` comments, because
zsh on macOS rejects them when they are pasted.

Output follows its command, with no text in between:

    .You should see
    [.output]
    ----
    include::expected/status.txt[]
    ----

Before comparing, the checker replaces these on both sides: UUIDs, task ids,
times, durations, versions, and the home folder (`/home/you` on the page). The
summary of a run lists every version that differs from the one on the page. A
line `...` stands for lines left out; the page fails if one of those lines
reports an error. Nothing else is loosened. Sort output that has no fixed order
in the command itself.

Besides these blocks a page may hold headings, paragraphs, lists, tables,
`[#anchor]` lines and `include::generated/NAME.adoc[]`. Every other construct is
an error, because it could show a command that nobody runs. Put a command that
stands inside a sentence between `+` signs when it holds `--` or `...`, as in
`` `+tool add name -- path+` ``; AsciiDoc changes these characters otherwise.

A file the reader has to save. The checker saves it in the home folder, and a
later step must use it:

    [source,toml,role=file]
    ----
    include::files/name.toml[]
    ----

### Attributes of a command block

| Attribute | Meaning |
| --- | --- |
| `expect-exit=1` | the command must end with this code |
| `timeout=600` | time limit in seconds; 300 without it |
| `terminal=second` | runs in another terminal, with a fresh shell |
| `role=long-running,terminal=second` | keeps running, such as a server; the page fails if it stops by itself |
| `answers="one\|two"` | the checker types these at the prompts, one each; the text above must say what the command asks for |
| `stops=second` | the checker presses Ctrl+C in that terminal first; the text above must say so |
| `role=only,platform=macos,tested-by=JOB` | runs on one system; needs a title such as `.macOS only` |
| `role=not-run,reason="needs a paid API key"` | never runs, and is listed in every summary; needs a title |

Prefer a block that runs. Use a local test endpoint in place of a paid key, and
an option such as `--yes` in place of a prompt.

## README files

Every code block in a README repeats a step, output or file of a page. Name it
on the line above:

    <!-- step: getting-started#install -->
    <!-- output: getting-started#status.txt -->

A repository with no pages keeps `steps.sh` and `expected/` in `docs/readme/`.
The README is then the page, its id is `readme`, and the attributes above go in
the same comment.

## Other Markdown pages

A page such as `docs/other.md` may show commands that no test runs. It must then
say so in this sentence: `Our tests do not run the commands on this page.` The
lock file lists these pages and the number of their blocks. Name the pages, or
the folder that holds them, with `--docs`.

## Commands

    python3 scripts/docs/doc_blocks.py check docs/tutorials --readme README.md --docs docs
    python3 scripts/docs/doc_blocks.py lock docs/tutorials --docs docs
    python3 scripts/docs/doc_blocks.py run docs/tutorials --page getting-started \
      --platform linux --job local --home /path/to/an/empty/folder
    python3 scripts/docs/test_doc_blocks.py

`check` runs no page command. `run` uses an empty folder as `HOME`, with none
of your settings. The pages use the standard ports, so run them on a machine
where nothing else does. `--real-home` uses your account and is refused outside
CI.

`run --prelude FILE` tests a build before it is released. The file holds
`NAME=value` lines and `serve URL FILE` lines. A `serve` line makes `curl` read
that address from the checkout. The log and the summary show each one.

`check` also refuses real task ids and home folders, which do not belong in
public text.
