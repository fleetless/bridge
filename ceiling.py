#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The ceiling: what is already over the size limits may not grow.

ruff refuses a new finding, and today's findings are baselined as line-level
``# noqa`` comments. But a ``# noqa: C901`` on a function that is too complex
today lets it get as complex as anyone likes, and nothing in ruff counts a
module's or a function's lines at all. This script closes that gap: every
module and function over a limit today is recorded in ``ceiling.json`` with
its size, and may not get bigger. A new module or function over a limit fails
too.

Three numbers, each with the limit the Fleetless coding guidelines set for Python:

* a module's lines: 800, and 2,000 for a test module (under ``test/``);
* a function's lines, from its ``def`` line to its last line, read with
  ``ast``: 80;
* a function's complexity, ruff's own count: ruff is run with only that rule
  selected, its threshold at 0 and ``# noqa`` ignored, so it reports every
  function. The limit is ``max-complexity`` in ``ruff.toml``.

The files are the ones ruff lints (``ruff check --show-files``), so
``ruff.toml``'s excludes hold here too.

A function is keyed by path and by its qualified name (``Class.method``,
``outer.inner``), not by line, so an edit above it does not re-key it and a
move can re-key it by hand. The same name twice in one module (a property's
getter and setter) gets ``#2``, ``#3`` in source order.

``ceiling.json`` holds ``pending``, the modules whose split is planned: their
growth is printed and does not fail, because the work that has to land before
the split has nowhere else to go. The split takes the module off the list.

No codename count, unlike the TypeScript repositories' ceilings: the bridge's
prose guard (``test/test_published_prose.py``) already refuses every review
codename and plan label in every published file, at a count of zero.

Standard library only: this runs on the host, beside a downloaded ruff
binary, and the test image has no pip.

    python3 ceiling.py --ruff PATH           check the tree against ceiling.json
    python3 ceiling.py --ruff PATH --write   write ceiling.json from the tree
                                             (keeps ``pending``)
"""

import argparse
import ast
import json
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent
BASELINE = ROOT / "ceiling.json"

MODULE_LINES = 800
TEST_MODULE_LINES = 2000
FUNCTION_LINES = 80

COMPLEX = re.compile(r"^`(.+)` is too complex \((\d+) > \d+\)$")


def complexity_limit():
    """``max-complexity`` from ruff.toml's ``[lint.mccabe]`` table.

    Read with a pattern rather than ``tomllib``, which Humble's Python 3.10
    does not have, so the script runs on every host the suite does."""
    text = (ROOT / "ruff.toml").read_text()
    table = re.search(r"^\[lint\.mccabe\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
    value = table and re.search(r"^max-complexity\s*=\s*(\d+)\s*$", table.group(1), re.M)
    if not value:
        raise SystemExit("ruff.toml: no max-complexity under [lint.mccabe]")
    return int(value.group(1))


def ruff(binary, *args):
    result = subprocess.run([binary, *args], cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise SystemExit(
            "{} {} exited {}:\n{}".format(binary, " ".join(args), result.returncode, result.stderr)
        )
    return result.stdout


def linted_files(binary):
    """The Python files ruff lints, relative to the repository, sorted."""
    files = []
    for line in ruff(binary, "check", "--show-files", ".").splitlines():
        path = pathlib.Path(line.strip())
        if path.suffix in (".py", ".pyi"):
            files.append(path.resolve().relative_to(ROOT).as_posix())
    return sorted(files)


def complexities(binary):
    """``{(path, def line): (name, complexity)}`` for every function ruff sees."""
    report = ruff(
        binary,
        "check",
        "--select",
        "C901",
        "--config",
        "lint.mccabe.max-complexity = 0",
        "--ignore-noqa",
        "--exit-zero",
        "--no-cache",
        "--output-format",
        "json",
        ".",
    )
    found = {}
    for diagnostic in json.loads(report):
        match = COMPLEX.match(diagnostic["message"])
        if diagnostic["code"] != "C901" or not match:
            raise SystemExit("unexpected ruff finding: {}".format(diagnostic["message"]))
        path = pathlib.Path(diagnostic["filename"]).resolve().relative_to(ROOT).as_posix()
        found[(path, diagnostic["location"]["row"])] = (match.group(1), int(match.group(2)))
    return found


def functions(tree):
    """``(qualified name, node)`` for every function, in source order."""
    out = []

    def visit(node, prefix):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = prefix + child.name
                if not isinstance(child, ast.ClassDef):
                    out.append((name, child))
                visit(child, name + ".")
            else:
                visit(child, prefix)

    visit(tree, "")
    return sorted(out, key=lambda item: (item[1].lineno, item[1].col_offset))


def measure(binary):
    limit = complexity_limit()
    scores = complexities(binary)
    modules, over = {}, {}
    for path in linted_files(binary):
        text = (ROOT / path).read_text(encoding="utf-8")
        lines = len(text.splitlines())
        if lines > (TEST_MODULE_LINES if path.startswith("test/") else MODULE_LINES):
            modules[path] = {"lines": lines}
        seen = {}
        for name, node in functions(ast.parse(text, filename=path)):
            scored = scores.pop((path, node.lineno), None)
            if scored is None or scored[0] != node.name:
                raise SystemExit(
                    "{}:{}: ruff reported no complexity for {}".format(path, node.lineno, name)
                )
            seen[name] = seen.get(name, 0) + 1
            key = name if seen[name] == 1 else "{} #{}".format(name, seen[name])
            entry = {}
            size = node.end_lineno - node.lineno + 1
            if size > FUNCTION_LINES:
                entry["lines"] = size
            if scored[1] > limit:
                entry["complexity"] = scored[1]
            if entry:
                over.setdefault(path, {})[key] = entry
    if scores:
        (path, row), (name, _) = next(iter(scores.items()))
        raise SystemExit("{}:{}: ruff scored {}, which ast did not find".format(path, row, name))
    return {"modules": modules, "functions": over}


def growth(now, was, label):
    """What grew in one entry: a number over the limit with no ceiling, or over its ceiling."""
    lines = []
    for metric, value in now.items():
        if metric not in was:
            lines.append(
                "{}{} {}, over the limit, and not in ceiling.json".format(label, metric, value)
            )
        elif value > was[metric]:
            lines.append("{}{} {}, ceiling {}".format(label, metric, value, was[metric]))
    return lines


def compare(current, baseline):
    pending = set(baseline.get("pending", {}))
    failures, printed = [], []

    def report(path, lines):
        (printed if path in pending else failures).extend(
            "{}: {}".format(path, line) for line in lines
        )

    for path, now in current["modules"].items():
        report(path, growth(now, baseline.get("modules", {}).get(path, {}), ""))
    for path, names in current["functions"].items():
        was = baseline.get("functions", {}).get(path, {})
        for name, now in names.items():
            report(path, growth(now, was.get(name, {}), "{}: ".format(name)))
    return failures, printed


def say(line, stream=sys.stdout):
    """One line of the report. A command-line tool on the host, so plain
    output rather than a logger: what it says is the whole of its result."""
    stream.write(line + "\n")


def sorted_dict(mapping):
    return {key: mapping[key] for key in sorted(mapping)}


def main():
    parser = argparse.ArgumentParser(description="What is over the size limits may not grow.")
    parser.add_argument("--ruff", default="ruff", help="the ruff binary (default: ruff on PATH)")
    parser.add_argument("--write", action="store_true", help="write ceiling.json from the tree")
    args = parser.parse_args()

    stored = json.loads(BASELINE.read_text()) if BASELINE.exists() else {}
    current = measure(args.ruff)
    if args.write:
        baseline = {
            "pending": stored.get("pending", {}),
            "modules": sorted_dict(current["modules"]),
            "functions": {
                path: sorted_dict(names)
                for path, names in sorted_dict(current["functions"]).items()
            },
        }
        BASELINE.write_text(json.dumps(baseline, indent=2) + "\n")
        count = sum(len(names) for names in baseline["functions"].values())
        say("ceiling.json: {} modules, {} functions".format(len(baseline["modules"]), count))
        return 0
    failures, printed = compare(current, stored)
    for line in printed:
        say("pending, not failed: {}".format(line))
    for line in failures:
        say("over the ceiling: {}".format(line), sys.stderr)
    if failures:
        say(
            "{} over the ceiling. Split the code; a move re-keys its entries in "
            "ceiling.json.".format(len(failures)),
            sys.stderr,
        )
        return 1
    say("ceiling: nothing grew")
    return 0


if __name__ == "__main__":
    sys.exit(main())
