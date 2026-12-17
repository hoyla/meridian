"""The coverage ledger: check it, and summarise it by class of story.

The ledger (reference/coverage_ledger/) logs facts as news organisations and
the statistical offices published them, and scores each against the Meridian
page a reporter could see at the time. docs/coverage-ledger.md says how to
keep it. This script does two things with it and needs neither the database
nor the network:

    python scripts/coverage_ledger.py check              # is the ledger well formed?
    python scripts/coverage_ledger.py check --base main  # ... and append-only since `main`?
    python scripts/coverage_ledger.py summary            # the review view, as Markdown

`check` exits 1 and lists every problem it finds. `summary` groups the latest
score of each fact by class of story and by device, and lists the facts
behind each class. That grouping is the point: the ledger is reviewed by
class, so that it changes what Meridian computes for a kind of story, and
does not become a list of single misses to patch.

Four files, all CSV, all append-only:

    facts.csv     what was published: one row per fact per story
    scores.csv    how Meridian did against a fact, on a date, against a build
    devices.csv   vocabulary: the framing devices coverage uses
    classes.csv   vocabulary: the classes of story on the beat

A fact is never edited once committed. A new reading of the same fact, or a
correction, is a new row. A fact is scored again by adding a row to
scores.csv (after a release, or after a deployment that changes the pages);
the latest row by date is the fact's current score and the earlier rows are
its history.
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

LEDGER_DIR = Path(__file__).resolve().parent.parent / "reference" / "coverage_ledger"

FACT_COLUMNS = [
    "fact_id", "release_source", "release_period", "release_published",
    "outlet", "via", "story_date", "story_url", "how_read", "read_on",
    "device", "story_class", "fact_as_published", "note",
]
SCORE_COLUMNS = [
    "fact_id", "scored_on", "scored_against", "score", "gap",
    "where_on_meridian", "scorer", "note",
]
VOCAB_COLUMNS = ["code", "label", "added_on", "note"]

# Whose release the fact rests on. 'other' is a fact from outside the three
# sources Meridian reads (car registrations, a commissioner's statement).
RELEASE_SOURCES = ("gacc", "eurostat", "hmrc", "other")
# What was actually read, which bounds what the row can be trusted for.
HOW_READ = (
    "official_release",   # the statistical office's own page
    "full_text",          # the story on its publisher's site
    "republication",      # an agency story on another outlet's site
    "search_excerpt",     # excerpts returned by a search, not the page
)
# yes:        stated on a page, on the same basis, with nothing to work out
# partly:     the same quantity on another basis (currency, window, partner
#             scope), or the inputs without the fact
# no:         on no page
# not_scored: could not be checked against that build
SCORES = ("yes", "partly", "no", "not_scored")
# Why the score is not a plain yes. A 'yes' can still carry 'placement'.
GAPS = (
    "",               # none
    "basis",          # another currency, window or partner scope
    "placement",      # on the page, but low, folded or in a table
    "not_computed",   # the data is held and nothing computes the fact
    "not_held",       # the data is not held
    "not_in_bundle",  # that build did not cover the period
)

_ID = re.compile(r"^[a-z0-9]+(-[a-zA-Z0-9]+)+-\d{2}$")
_PERIOD = re.compile(r"^\d{4}(-(0[1-9]|1[0-2]|Q[1-4]))?$")
_QUOTED = re.compile(r"\"([^\"]*)\"|“([^”]*)”")
# A fact is logged in our words. A quotation is kept short enough to stay a
# quotation: this many words at most.
MAX_QUOTED_WORDS = 15


@dataclass
class Ledger:
    facts: list[dict] = field(default_factory=list)
    scores: list[dict] = field(default_factory=list)
    devices: list[dict] = field(default_factory=list)
    classes: list[dict] = field(default_factory=list)
    # Problems met while reading (a missing file, wrong columns), reported
    # by check() with everything else.
    read_problems: list[str] = field(default_factory=list)


def _read(path: Path, columns: list[str], problems: list[str]) -> list[dict]:
    if not path.exists():
        problems.append(f"{path.name}: file missing")
        return []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != columns:
            problems.append(f"{path.name}: columns are {reader.fieldnames}, expected {columns}")
            return []
        return [dict(row, _line=i) for i, row in enumerate(reader, start=2)]


def load(directory: Path = LEDGER_DIR) -> Ledger:
    led = Ledger()
    led.facts = _read(directory / "facts.csv", FACT_COLUMNS, led.read_problems)
    led.scores = _read(directory / "scores.csv", SCORE_COLUMNS, led.read_problems)
    led.devices = _read(directory / "devices.csv", VOCAB_COLUMNS, led.read_problems)
    led.classes = _read(directory / "classes.csv", VOCAB_COLUMNS, led.read_problems)
    return led


def _is_day(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return len(text) == 10


def _is_day_or_month(text: str) -> bool:
    return _is_day(text) or bool(re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", text))


def check(led: Ledger) -> list[str]:
    """Every problem in the ledger, as 'file:line: what'. Empty when sound."""
    out = list(led.read_problems)

    def bad(name: str, row: dict, what: str) -> None:
        out.append(f"{name}:{row['_line']}: {what}")

    for name, rows in (("devices.csv", led.devices), ("classes.csv", led.classes)):
        seen: set[str] = set()
        for row in rows:
            code = row["code"]
            if not re.fullmatch(r"[a-z][a-z0-9_]*", code):
                bad(name, row, f"code {code!r} is not lower_snake_case")
            if code in seen:
                bad(name, row, f"code {code!r} appears twice")
            seen.add(code)
            if not row["label"].strip():
                bad(name, row, "label is empty")
            if not _is_day(row["added_on"]):
                bad(name, row, f"added_on {row['added_on']!r} is not YYYY-MM-DD")
    devices = {r["code"] for r in led.devices}
    classes = {r["code"] for r in led.classes}

    ids: set[str] = set()
    for row in led.facts:
        fid = row["fact_id"]
        if not _ID.match(fid):
            bad("facts.csv", row, f"fact_id {fid!r} should read like "
                                  "'gacc-2026-11-ap-01' (source, period, outlet, number)")
        if fid in ids:
            bad("facts.csv", row, f"fact_id {fid!r} appears twice")
        ids.add(fid)
        if row["release_source"] not in RELEASE_SOURCES:
            bad("facts.csv", row, f"release_source {row['release_source']!r} "
                                  f"is not one of {RELEASE_SOURCES}")
        if not _PERIOD.match(row["release_period"]):
            bad("facts.csv", row, f"release_period {row['release_period']!r} is not "
                                  "YYYY, YYYY-MM or YYYY-Qn")
        if row["release_published"] and not _is_day(row["release_published"]):
            bad("facts.csv", row, f"release_published {row['release_published']!r} "
                                  "is not YYYY-MM-DD (or empty where not known)")
        if not row["outlet"].strip():
            bad("facts.csv", row, "outlet is empty")
        if row["story_date"] and not _is_day_or_month(row["story_date"]):
            bad("facts.csv", row, f"story_date {row['story_date']!r} is not YYYY-MM-DD "
                                  "or YYYY-MM (or empty where not known)")
        if not re.match(r"^https?://\S+$", row["story_url"]):
            bad("facts.csv", row, "story_url is not a URL")
        if row["how_read"] not in HOW_READ:
            bad("facts.csv", row, f"how_read {row['how_read']!r} is not one of {HOW_READ}")
        if not _is_day(row["read_on"]):
            bad("facts.csv", row, f"read_on {row['read_on']!r} is not YYYY-MM-DD")
        if row["device"] not in devices:
            bad("facts.csv", row, f"device {row['device']!r} is not in devices.csv")
        if row["story_class"] not in classes:
            bad("facts.csv", row, f"story_class {row['story_class']!r} is not in classes.csv")
        fact = row["fact_as_published"].strip()
        if not fact:
            bad("facts.csv", row, "fact_as_published is empty")
        for m in _QUOTED.finditer(fact):
            words = len((m.group(1) or m.group(2) or "").split())
            if words > MAX_QUOTED_WORDS:
                bad("facts.csv", row, f"a quotation of {words} words: log the fact in "
                                      f"our words and quote at most {MAX_QUOTED_WORDS}")

    keys: set[tuple] = set()
    for row in led.scores:
        if row["fact_id"] not in ids:
            bad("scores.csv", row, f"fact_id {row['fact_id']!r} is not in facts.csv")
        if not _is_day(row["scored_on"]):
            bad("scores.csv", row, f"scored_on {row['scored_on']!r} is not YYYY-MM-DD")
        if not row["scored_against"].strip():
            bad("scores.csv", row, "scored_against is empty: name the bundle or build")
        if row["score"] not in SCORES:
            bad("scores.csv", row, f"score {row['score']!r} is not one of {SCORES}")
        if row["gap"] not in GAPS:
            bad("scores.csv", row, f"gap {row['gap']!r} is not one of {GAPS}")
        if row["score"] in ("partly", "no") and not row["gap"]:
            bad("scores.csv", row, f"a score of {row['score']!r} needs a gap")
        if row["score"] != "not_scored" and not row["where_on_meridian"].strip():
            bad("scores.csv", row, "where_on_meridian is empty: say where the fact is, "
                                   "or what the page has in its place")
        if not row["scorer"].strip():
            bad("scores.csv", row, "scorer is empty")
        key = (row["fact_id"], row["scored_on"], row["scored_against"])
        if key in keys:
            bad("scores.csv", row, f"{key} is scored twice")
        keys.add(key)
    return out


def appended_only(base_text: str, current_text: str, name: str) -> list[str]:
    """Problems if `current_text` is not `base_text` with rows added at the
    end. Every committed row must still be there, unchanged and in place."""
    base = list(csv.reader(io.StringIO(base_text)))
    current = list(csv.reader(io.StringIO(current_text)))
    out = []
    if len(current) < len(base):
        out.append(f"{name}: {len(base) - len(current)} row(s) removed since the base")
    for i, (was, now) in enumerate(zip(base, current), start=1):
        if was != now:
            out.append(f"{name}:{i}: a committed row was changed "
                       f"(was {was[0]!r}). Add a row; do not edit one")
    return out


def _git_show(ref: str, path: Path) -> str | None:
    """The file at `ref`, or None if it did not exist there."""
    top = Path(__file__).resolve().parent.parent
    rel = path.resolve().relative_to(top).as_posix()
    got = subprocess.run(["git", "-C", str(top), "show", f"{ref}:{rel}"],
                         capture_output=True, text=True)
    return got.stdout if got.returncode == 0 else None


def check_against(ref: str, directory: Path = LEDGER_DIR) -> list[str]:
    out = []
    for name in ("facts.csv", "scores.csv", "devices.csv", "classes.csv"):
        base = _git_show(ref, directory / name)
        if base is None:
            continue                      # new since the base
        out += appended_only(base, (directory / name).read_text(encoding="utf-8"), name)
    return out


def latest_scores(led: Ledger) -> dict[str, dict]:
    """Each fact's current score: its latest row by date (the later row in
    the file where two share a date)."""
    out: dict[str, dict] = {}
    for row in led.scores:
        held = out.get(row["fact_id"])
        if held is None or row["scored_on"] >= held["scored_on"]:
            out[row["fact_id"]] = row
    return out


def _tally(led: Ledger, column: str) -> dict[str, Counter]:
    latest = latest_scores(led)
    out: dict[str, Counter] = defaultdict(Counter)
    for fact in led.facts:
        score = (latest.get(fact["fact_id"]) or {}).get("score") or "not_scored"
        out[fact[column]][score] += 1
    return out


def _table(title: str, vocab: list[dict], tally: dict[str, Counter]) -> list[str]:
    out = [f"## {title}", "",
           "| | Facts | Yes | Partly | No | Not scored |",
           "|---|---:|---:|---:|---:|---:|"]
    for v in vocab:
        c = tally.get(v["code"]) or Counter()
        n = sum(c.values())
        out.append(f"| {v['label']} | {n} | {c['yes']} | {c['partly']} | {c['no']} | "
                   f"{c['not_scored']} |")
    return out + [""]


def summary(led: Ledger) -> str:
    """The review view: scores by class and by device, then the facts behind
    each class. Markdown."""
    latest = latest_scores(led)
    total = Counter((latest.get(f["fact_id"]) or {}).get("score") or "not_scored"
                    for f in led.facts)
    stories = {f["story_url"] for f in led.facts}
    reads = sorted({f["read_on"] for f in led.facts})
    out = [
        "# Coverage ledger: summary", "",
        f"{len(led.facts)} facts from {len(stories)} stories and releases, read "
        f"between {reads[0]} and {reads[-1]}." if led.facts else "No facts logged.",
        f"Latest scores: {total['yes']} yes, {total['partly']} partly, {total['no']} no, "
        f"{total['not_scored']} not scored.", "",
    ]
    out += _table("By class of story", led.classes, _tally(led, "story_class"))
    out += _table("By device", led.devices, _tally(led, "device"))
    gaps = Counter((latest.get(f["fact_id"]) or {}).get("gap") or "none" for f in led.facts
                   if (latest.get(f["fact_id"]) or {}).get("score") in ("partly", "no"))
    out += ["## Why facts were missed or only partly covered", ""]
    out += [f"- {gap}: {n}" for gap, n in gaps.most_common()] or ["- nothing missed"]
    out += ["", "## The facts behind each class", ""]
    by_class: dict[str, list[dict]] = defaultdict(list)
    for fact in led.facts:
        by_class[fact["story_class"]].append(fact)
    for cls in led.classes:
        rows = by_class.get(cls["code"])
        if not rows:
            continue
        out += [f"### {cls['label']}", ""]
        for fact in rows:
            s = latest.get(fact["fact_id"]) or {}
            score = s.get("score") or "not_scored"
            where = f" {s['where_on_meridian']}" if s.get("where_on_meridian") else ""
            when = f" (scored {s['scored_on']})" if s.get("scored_on") else ""
            out.append(f"- **{score}**{when}: {fact['fact_as_published']} "
                       f"[{fact['outlet']}, {fact['fact_id']}]{where}")
        out.append("")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="validate the ledger; exit 1 on any problem")
    c.add_argument("--base", metavar="REF",
                   help="also require that every row committed at this git ref is "
                        "still present and unchanged (append-only)")
    sub.add_parser("summary", help="print the review view as Markdown")
    for s in sub.choices.values():
        s.add_argument("--dir", type=Path, default=LEDGER_DIR, help=argparse.SUPPRESS)
    args = p.parse_args(argv)

    led = load(args.dir)
    if args.cmd == "summary":
        print(summary(led))
        return 0
    problems = check(led)
    if args.base:
        problems += check_against(args.base, args.dir)
    for line in problems:
        print(line)
    if problems:
        print(f"{len(problems)} problem(s).")
        return 1
    print(f"Coverage ledger OK: {len(led.facts)} facts, {len(led.scores)} scores, "
          f"{len(led.devices)} devices, {len(led.classes)} classes.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
