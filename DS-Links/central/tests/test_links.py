"""DS-LINKS (2026-12-29): why tables do or do not link, and links a person declares (relationships.yaml).

The data is shaped like a real DWH delivery: product and branch codes partly missing from their masters, an
employee code written as a decimal in the fact (12345.0, with blanks), a self-referencing manager column, and a
future-dated persistency table that is the largest.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from dsc import links as lk
from dsc.config import load
from dsc.onboard import draft, load_tables, structure, write
from dsc.validate import validate


def make(d: Path, blank_emp: bool) -> Path:
    r = np.random.default_rng(7)
    d.mkdir(parents=True, exist_ok=True)
    prods = [f"P{i:03}" for i in range(100)]
    branches = [f"B{i:03}" for i in range(50)]
    pd.DataFrame({"P_PRODUCT_ID": prods, "PRODUCT_CATEGORY": r.choice(["TERM", "ULIP", "TRAD"], 100)}) \
        .to_parquet(d / "dim_product.parquet")
    pd.DataFrame({"BRANCH_CODE": branches, "REGION": [["North", "South", "East", "West"][i % 4] for i in range(50)]}) \
        .to_parquet(d / "dim_branch.parquet")
    emp = [10000 + i for i in range(300)]
    pd.DataFrame({"EMP": pd.array(emp[:270] + ([None] * 30 if blank_emp else emp[270:]), dtype="Int64"),
                  "DESIGNATION": r.choice(["SM", "RM"], 300),
                  "MANAGER_EMP": pd.array([None] + [emp[i // 5] for i in range(1, 300)], dtype="Int64")}) \
        .to_parquet(d / "dim_emp.parquet")
    n, last = 20_000, pd.Timestamp("2026-12-22")
    f = pd.DataFrame({"POL_REF": [f"L{i}" for i in range(n)],
                      "PRODUCT_ID": r.choice(prods + ["OLD1", "OLD2", "OLD3"], n),      # 97.1% of codes found
                      "BRANCH_CODE": r.choice(branches + ["X1", "X2"], n),               # 96.2%
                      "EMP": r.choice(emp[:270], n).astype(float),                        # float, as with blanks
                      "LOGIN_DATE": (last - pd.to_timedelta(r.integers(0, 540, n), unit="D")).normalize(),
                      "ANNUALISED_PREMIUM": r.integers(5000, 200000, n).astype(float), "PT": r.integers(5, 30, n)})
    f.loc[:150, "EMP"] = np.nan
    f.to_parquet(d / "fact_login.parquet")
    m = 50_000
    pd.DataFrame({"PERSISTENCY_ID": [f"Q{i}" for i in range(m)], "PRODUCT_ID": r.choice(prods, m),
                  "DUE_DATE": (last + pd.to_timedelta(r.integers(-400, 640, m), unit="D")).normalize(),
                  "DUE_PREMIUM": r.integers(5000, 200000, m).astype(float)}).to_parquet(d / "fact_persistency.parquet")
    return d


@pytest.fixture(scope="module")
def blank(tmp_path_factory):
    return make(tmp_path_factory.mktemp("blank"), True)


@pytest.fixture(scope="module")
def full(tmp_path_factory):
    return make(tmp_path_factory.mktemp("full"), False)


REL = {"main": "fact_login",
       "links": {"fact_login.PRODUCT_ID": "dim_product.P_PRODUCT_ID", "fact_login.BRANCH_CODE": "dim_branch.BRANCH_CODE",
                 "fact_login.EMP": "dim_emp.EMP"},
       "reporting_line": {"dim_emp": "MANAGER_EMP"}, "not_links": ["fact_login.PT"]}


def test_report_says_why_each_link_is_not_made(blank):
    st = structure(load_tables(blank))
    refused = {(x["from"], x["to"]): " ".join(x["reasons"]) for x in st["link_report"]["refused"]}
    assert "needs over 98%" in refused[("fact_login.PRODUCT_ID", "dim_product.P_PRODUCT_ID")]
    assert "needs over 98%" in refused[("fact_login.BRANCH_CODE", "dim_branch.BRANCH_CODE")]
    assert "10.0% of its rows are blank" in refused[("fact_login.EMP", "dim_emp.EMP")]
    nokey = {k["table"]: k for k in st["link_report"]["keys"] if not k["key"]}
    assert "dim_emp" in nokey and "blank" in nokey["dim_emp"]["near"][0]["problems"][0]
    assert st["main"].name == "fact_persistency"                 # the guess the declarations below correct
    text = "\n".join(lk.lines(st["link_report"]))
    assert "Links NOT made, and why" in text and "OLD1" not in text   # shapes and counts, never values


def test_declared_links_are_used_as_given(full, tmp_path):
    ws = tmp_path / "ws"
    res = draft(full, ws, "All India", relationships=REL)
    r = res["review"]
    assert r["main"] == "fact_login"
    assert r["joins"]["fact_login.EMP"] == "dim_emp" and r["trees"] == {"dim_emp": "MANAGER_EMP"}
    assert "fact_login.PT" not in r["joins"]
    assert {"fact_login.PRODUCT_ID", "fact_login.EMP", "dim_emp.MANAGER_EMP"} <= set(r["declared"])
    assert any("3 of" not in n and "not in dim_product" in n for n in r["link_notes"])
    write(res, ws)
    errors, _ = validate(load(ws / "config"))
    assert not errors, errors
    ents = yaml.safe_load((ws / "config" / "entities.yaml").read_text(encoding="utf-8"))["entity_types"]
    assert any(e.get("kind") == "tree" and e["parent"] == "MANAGER_EMP" for e in ents.values())
    review = (ws / "REVIEW.md").read_text(encoding="utf-8")
    assert "declared in relationships.yaml" in review and "## Links not made, and why" in review


def test_a_key_with_blanks_is_refused_with_the_fix(blank, tmp_path):
    with pytest.raises(SystemExit) as e:
        draft(blank, tmp_path / "ws", relationships=REL)
    assert "dim_emp.EMP can't be dim_emp's key: 10.0% of its rows are blank" in str(e.value)
    assert "Fix it in the Pipeline" in str(e.value)


def test_guess_others_false_and_unknown_names(full, tmp_path):
    st = structure(load_tables(full), {**REL, "guess_others": False})
    assert "fact_persistency.PRODUCT_ID" not in st["joins"]          # not declared, not guessed
    st = structure(load_tables(full), {"links": {"fact_login.EMPX": "dim_emp.EMP"}, "main": "fact_logins"})
    assert any("fact_login has no column EMPX" in p for p in st["problems"])
    assert any("main: no table fact_logins" in p for p in st["problems"])


def test_check_link_spots_codes_written_differently(tmp_path):
    d = tmp_path / "d"
    d.mkdir()
    pd.DataFrame({"EMP": [str(1000 + i) for i in range(50)]}).to_parquet(d / "dim_emp.parquet")
    pd.DataFrame({"EMP": [f"{1000 + i % 50}.0 " for i in range(200)],
                  "D": pd.Timestamp("2026-12-01")}).to_parquet(d / "fact_x.parquet")
    by = {t.name: t for t in load_tables(d)}
    r = lk.check_link(by, "fact_x.EMP", "dim_emp.EMP")
    assert r["found"] == 0 and r["found_after_cleanup"] == 1.0 and not r["ok"]
    assert "written differently" in r["problems"][0] and "clean: code" in r["problems"][0]
    assert r["missing_shapes"] == {"9.9": 50}


def test_relationships_file_is_drafted_once_and_then_kept(full, tmp_path):
    from argparse import Namespace
    from dsc.__main__ import cmd_onboard
    ws = tmp_path / "ws"
    a = Namespace(data=str(full), out=str(ws), name="All", fy_start=4, preview=False, force=True, main="fact_login",
                  min_match=0.95, relationships=None, no_relationships=False)
    assert cmd_onboard(a) == 0
    first = (ws / lk.REL_FILE).read_text(encoding="utf-8")
    doc = lk.parse(first)
    assert doc["main"] == "fact_login" and doc["links"]["fact_login.PRODUCT_ID"] == "dim_product.P_PRODUCT_ID"
    (ws / lk.REL_FILE).write_text(yaml.safe_dump({**doc, "not_links": ["fact_login.BRANCH_CODE"]}), encoding="utf-8")
    a.main, a.min_match = None, None
    assert cmd_onboard(a) == 0                                       # uses the edited file, does not rewrite it
    assert "fact_login.BRANCH_CODE" in lk.parse((ws / lk.REL_FILE).read_text(encoding="utf-8"))["not_links"]


@pytest.mark.parametrize("text, message", [
    ("links: [a]", "links: must be a mapping"),
    ("mains: x", "unknown entries"),
    ("links: {fact_login: dim_emp}", "table.column: table.column"),
    ("min_match: 2", "min_match"),
    ("main: [", "not valid YAML")])
def test_parse_refuses_bad_files(text, message):
    with pytest.raises(ValueError, match=message.replace("[", r"\[")):
        lk.parse(text)
