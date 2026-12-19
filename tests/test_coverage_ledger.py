"""The coverage ledger (reference/coverage_ledger/) and the script that checks
and summarises it (scripts/coverage_ledger.py). See docs/coverage-ledger.md.

The first test runs the checker over the ledger as committed, so a malformed
row fails the build. The rest pin the checker's own rules on small ledgers
written to a temporary directory. No database and no network.
"""
from __future__ import annotations

import csv

import pytest

from scripts import coverage_ledger as cl


# -- the ledger as committed ---------------------------------------------------


def test_the_committed_ledger_is_well_formed():
    led = cl.load()
    assert cl.check(led) == []
    assert led.facts and led.scores


def test_the_reviews_vocabularies_are_all_there():
    """The twelve devices and fourteen classes of the review of 15 December
    2026, by their labels. Later additions carry a later date and a reason."""
    led = cl.load()
    review_devices = [d for d in led.devices if d["added_on"] == "2026-12-15"]
    review_classes = [c for c in led.classes if c["added_on"] == "2026-12-15"]
    assert len(review_devices) == 12 and len(review_classes) == 14
    assert {d["label"] for d in review_devices} >= {
        'Record or "since" marker on a level', "Count above a threshold",
        "Fresh-month balance", "Running total against a known year",
        "Value against volume", "Policy clock", "Forecast comparison"}
    assert {c["label"] for c in review_classes} >= {
        "Record or streak in a headline figure", "Revision that changes a figure",
        "A claim the data does not support", "UK angle"}
    for row in led.devices + led.classes:
        if row["added_on"] != "2026-12-15":
            assert row["note"].strip(), f"{row['code']} was added later and says why"


def test_every_logged_fact_cites_what_was_read_and_when():
    led = cl.load()
    for fact in led.facts:
        assert fact["story_url"].startswith("http")
        assert fact["how_read"] in cl.HOW_READ and fact["read_on"]
    # The Guardian's pages were read as search excerpts only, and say so.
    guardian = [f for f in led.facts if f["outlet"] == "Guardian"]
    assert guardian and {f["how_read"] for f in guardian} == {"search_excerpt"}


def test_the_summary_of_the_committed_ledger_counts_every_fact_once():
    led = cl.load()
    text = cl.summary(led)
    assert text.startswith("# Coverage ledger: summary")
    latest = cl.latest_scores(led)
    counted = {s: 0 for s in cl.SCORES}
    for fact in led.facts:
        counted[(latest.get(fact["fact_id"]) or {}).get("score") or "not_scored"] += 1
    assert (f"Latest scores: {counted['yes']} yes, {counted['partly']} partly, "
            f"{counted['no']} no, {counted['not_scored']} not scored.") in text
    assert sum(counted.values()) == len(led.facts)
    # The release of 16 December 2026 is in, scored against the page
    # published that day.
    assert "The EU's deficit with China was €42.2bn in October 2026" in text


# -- the checker's rules, on a small ledger ------------------------------------


FACT = dict(
    fact_id="gacc-2026-11-ap-01", release_source="gacc", release_period="2026-11",
    release_published="2026-12-08", outlet="AP", via="", story_date="2026-12-08",
    story_url="https://example.org/story", how_read="full_text", read_on="2026-12-15",
    device="record_or_since", story_class="headline", fact_as_published="A record.",
    note="")
SCORE = dict(
    fact_id="gacc-2026-11-ap-01", scored_on="2026-12-15", scored_against="bundle A",
    score="no", gap="not_computed", where_on_meridian="No record marker.",
    scorer="tester", note="")
VOCAB = dict(code="record_or_since", label="Record", added_on="2026-12-15", note="")


def _write(tmp_path, *, facts=(FACT,), scores=(SCORE,),
           devices=(VOCAB,), classes=(dict(VOCAB, code="headline", label="Headline"),)):
    for name, cols, rows in (("facts.csv", cl.FACT_COLUMNS, facts),
                             ("scores.csv", cl.SCORE_COLUMNS, scores),
                             ("devices.csv", cl.VOCAB_COLUMNS, devices),
                             ("classes.csv", cl.VOCAB_COLUMNS, classes)):
        with open(tmp_path / name, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    return cl.load(tmp_path)


def test_a_sound_small_ledger_passes(tmp_path):
    assert cl.check(_write(tmp_path)) == []


@pytest.mark.parametrize("change, problem", [
    (dict(fact_id="Not An Id"), "should read like 'gacc-2026-11-ap-01'"),
    (dict(release_source="comtrade"), "release_source 'comtrade' is not one of"),
    (dict(release_period="Nov 2026"), "release_period 'Nov 2026' is not"),
    (dict(release_published="8 December"), "release_published '8 December' is not YYYY-MM-DD"),
    (dict(outlet=" "), "outlet is empty"),
    (dict(story_date="2026-13"), "story_date '2026-13' is not"),
    (dict(story_url="ajc.com/story"), "story_url is not a URL"),
    (dict(how_read="skimmed"), "how_read 'skimmed' is not one of"),
    (dict(read_on="2026-12"), "read_on '2026-12' is not YYYY-MM-DD"),
    (dict(device="vibes"), "device 'vibes' is not in devices.csv"),
    (dict(story_class="scoop"), "story_class 'scoop' is not in classes.csv"),
    (dict(fact_as_published=""), "fact_as_published is empty"),
])
def test_a_malformed_fact_is_named_with_its_line(tmp_path, change, problem):
    problems = cl.check(_write(tmp_path, facts=(dict(FACT, **change),),
                               scores=() if "fact_id" in change else (SCORE,)))
    assert len(problems) == 1, problems
    assert problems[0].startswith("facts.csv:2: ") and problem in problems[0]


def test_a_month_is_enough_for_a_story_date_and_a_quarter_for_a_period(tmp_path):
    fact = dict(FACT, story_date="2026-12", release_period="2026-Q3", release_published="")
    assert cl.check(_write(tmp_path, facts=(fact,))) == []
    assert cl.check(_write(tmp_path, facts=(dict(fact, story_date="", release_period="2026"),))) == []


def test_a_long_quotation_is_refused_and_a_short_one_kept(tmp_path):
    short = 'The deficit "could exceed the previous record of 397 billion euros set in 2022".'
    assert cl.check(_write(tmp_path, facts=(dict(FACT, fact_as_published=short),))) == []
    long = '"' + " ".join(["word"] * 16) + '"'
    (problem,) = cl.check(_write(tmp_path, facts=(dict(FACT, fact_as_published=long),)))
    assert "a quotation of 16 words" in problem and "quote at most 15" in problem


def test_two_facts_cannot_share_an_id(tmp_path):
    (problem,) = cl.check(_write(tmp_path, facts=(FACT, dict(FACT, outlet="Reuters"))))
    assert problem == "facts.csv:3: fact_id 'gacc-2026-11-ap-01' appears twice"


@pytest.mark.parametrize("change, problem", [
    (dict(fact_id="gacc-2026-11-ap-99"), "is not in facts.csv"),
    (dict(scored_on="yesterday"), "scored_on 'yesterday' is not YYYY-MM-DD"),
    (dict(scored_against=""), "scored_against is empty"),
    (dict(score="mostly"), "score 'mostly' is not one of"),
    (dict(gap="vibes"), "gap 'vibes' is not one of"),
    (dict(gap=""), "a score of 'no' needs a gap"),
    (dict(where_on_meridian=""), "where_on_meridian is empty"),
    (dict(scorer=""), "scorer is empty"),
])
def test_a_malformed_score_is_named_with_its_line(tmp_path, change, problem):
    problems = cl.check(_write(tmp_path, scores=(dict(SCORE, **change),)))
    assert len(problems) == 1, problems
    assert problems[0].startswith("scores.csv:2: ") and problem in problems[0]


def test_a_fact_not_yet_checked_needs_no_place_on_the_page(tmp_path):
    score = dict(SCORE, score="not_scored", gap="not_in_bundle", where_on_meridian="")
    assert cl.check(_write(tmp_path, scores=(score,))) == []


def test_a_yes_can_say_the_fact_sits_low_on_the_page(tmp_path):
    score = dict(SCORE, score="yes", gap="placement", where_on_meridian="Commodity table.")
    assert cl.check(_write(tmp_path, scores=(score,))) == []


def test_the_same_fact_cannot_be_scored_twice_against_one_build_on_one_day(tmp_path):
    (problem,) = cl.check(_write(tmp_path, scores=(SCORE, dict(SCORE, score="yes", gap=""))))
    assert "is scored twice" in problem and problem.startswith("scores.csv:3: ")


def test_a_missing_file_or_a_changed_header_is_reported_not_raised(tmp_path):
    led = _write(tmp_path)
    (tmp_path / "scores.csv").unlink()
    (tmp_path / "devices.csv").write_text("code,label\nx,y\n", encoding="utf-8")
    problems = cl.check(cl.load(tmp_path))
    assert "scores.csv: file missing" in problems
    assert any(p.startswith("devices.csv: columns are ['code', 'label']") for p in problems)
    assert led.facts                                  # the first read was sound


# -- scoring again adds a row; the latest row is the score ---------------------


def test_the_latest_score_is_the_current_one_and_the_earlier_one_is_kept(tmp_path):
    later = dict(SCORE, scored_on="2027-01-14", scored_against="bundle B", score="yes",
                 gap="", where_on_meridian="GACC-only tab, line 1.")
    led = _write(tmp_path, scores=(SCORE, later))
    assert cl.check(led) == []
    assert cl.latest_scores(led)["gacc-2026-11-ap-01"]["score"] == "yes"
    assert [s["score"] for s in led.scores] == ["no", "yes"]      # history intact
    text = cl.summary(led)
    assert "Latest scores: 1 yes, 0 partly, 0 no, 0 not scored." in text
    assert "- **yes** (scored 2027-01-14): A record. [AP, gacc-2026-11-ap-01] GACC-only tab, line 1." in text


def test_of_two_scores_on_one_day_the_later_row_stands(tmp_path):
    second = dict(SCORE, scored_against="bundle B", score="partly", gap="basis")
    led = _write(tmp_path, scores=(SCORE, second))
    assert cl.latest_scores(led)["gacc-2026-11-ap-01"]["score"] == "partly"


def test_the_summary_groups_by_class_and_by_device_and_counts_unscored_facts(tmp_path):
    other = dict(FACT, fact_id="gacc-2026-11-ap-02", fact_as_published="A second fact.")
    led = _write(tmp_path, facts=(FACT, other))
    text = cl.summary(led)
    assert "2 facts from 1 stories and releases, read between 2026-12-15 and 2026-12-15." in text
    assert "Latest scores: 0 yes, 0 partly, 1 no, 1 not scored." in text
    assert "| Headline | 2 | 0 | 0 | 1 | 1 |" in text
    assert "| Record | 2 | 0 | 0 | 1 | 1 |" in text
    assert "- not_computed: 1" in text
    assert "- **not_scored**: A second fact. [AP, gacc-2026-11-ap-02]" in text


# -- append-only ---------------------------------------------------------------


BASE = "fact_id,score\na,no\nb,partly\n"


def test_rows_added_at_the_end_are_append_only():
    assert cl.appended_only(BASE, BASE + "c,yes\n", "scores.csv") == []
    assert cl.appended_only(BASE, BASE, "scores.csv") == []


def test_an_edited_row_is_caught():
    (problem,) = cl.appended_only(BASE, "fact_id,score\na,yes\nb,partly\n", "scores.csv")
    assert problem.startswith("scores.csv:2: a committed row was changed (was 'a')")
    assert "Add a row; do not edit one" in problem


def test_a_removed_row_is_caught():
    problems = cl.appended_only(BASE, "fact_id,score\na,no\n", "scores.csv")
    assert problems == ["scores.csv: 1 row(s) removed since the base"]


def test_a_row_inserted_above_committed_rows_is_caught():
    problems = cl.appended_only(BASE, "fact_id,score\nz,no\na,no\nb,partly\n", "scores.csv")
    assert len(problems) == 2 and all("a committed row was changed" in p for p in problems)


def test_the_command_line_checks_and_summarises(tmp_path, capsys):
    _write(tmp_path)
    assert cl.main(["check", "--dir", str(tmp_path)]) == 0
    assert "Coverage ledger OK: 1 facts, 1 scores, 1 devices, 1 classes." in capsys.readouterr().out
    assert cl.main(["summary", "--dir", str(tmp_path)]) == 0
    assert "# Coverage ledger: summary" in capsys.readouterr().out
    _write(tmp_path, scores=(dict(SCORE, score="mostly"),))
    assert cl.main(["check", "--dir", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "score 'mostly' is not one of" in out and "1 problem(s)." in out
