"""DS-LINKS (2026-12-29): codes written differently in two tables still link.

A notebook that saves a number column with blanks writes 12345.0 and "nan"; the people table writes 12345. The draft
must find the link anyway (same column name, codes compared after clean-up), make both ends text with `clean: code`,
and the build must then match every row. `orphans: keep` keeps a row whose code is not in the master.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from argparse import Namespace
from pathlib import Path

import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "pipeline"))
import engine  # noqa: E402
import workspace as w  # noqa: E402

HAS_IO = all(importlib.util.find_spec(m) for m in ("pyarrow", "deltalake"))


def test_clean_code():
    raw = pd.Series([" 12345.0", "nan", "NULL", "#N/A", "012", "E1234", "", "-12.00", None, "12.5"])
    assert engine.clean_code(raw).tolist() == ["12345", "", "", "", "012", "E1234", "", "-12", None, "12.5"]


@pytest.fixture
def ws(tmp_path):
    ps = w.paths("realshape", tmp_path)
    ps["bronze"].mkdir(parents=True)
    emp = [str(10000 + i) for i in range(60)]
    pd.DataFrame({"EMP": emp, "NAME": [f"P{i}" for i in range(60)],
                  "MANAGER_CODE": [""] + [emp[i // 5] for i in range(1, 60)]}).to_csv(ps["bronze"] / "dim_emp.csv",
                                                                                     index=False)
    n = 300
    codes = [f"{emp[i % 60]}.0" for i in range(n)]          # as a notebook writes a number column with blanks
    codes[5], codes[6], codes[7] = "nan", " " + emp[3] + " ", ""
    pd.DataFrame({"POL_NO": [f"L{i}" for i in range(n)], "EMP": codes,
                  "LOGIN_DATE": ["2026-12-01"] * n, "AMOUNT": [100.5] * n}).to_csv(ps["bronze"] / "fact_login.csv",
                                                                                    index=False)
    return ps


def test_draft_links_codes_written_differently(ws):
    s = w.draft("realshape", ws)
    t = s["tables"]
    assert t["dim_emp"]["key"] == "EMP"
    assert t["fact_login"]["references"]["EMP"] == "dim_emp.EMP"
    assert t["dim_emp"]["references"]["MANAGER_CODE"] == "dim_emp.EMP"
    for tab, col in (("dim_emp", "EMP"), ("fact_login", "EMP"), ("dim_emp", "MANAGER_CODE")):
        assert t[tab]["columns"][col] == {**t[tab]["columns"][col], "type": "str", "clean": "code"}, (tab, col)


@pytest.mark.skipif(not HAS_IO, reason="needs pyarrow and deltalake")
def test_build_matches_every_row_and_keeps_orphans_when_asked(ws, capsys):
    s = w.draft("realshape", ws)
    s.pop("_near_links", None)
    w.write_schema(s, ws["schema"])
    assert w.cmd_build(Namespace(name="realshape", dry_run=False), ws) == 0
    silver = pd.read_parquet(ws["silver"] / "fact_login.parquet")
    assert len(silver) == 300                                         # nothing rejected
    assert set(silver.EMP.dropna()) <= {str(10000 + i) for i in range(60)}
    assert silver.EMP.isna().sum() == 2                               # "nan" and "" are blanks, not codes

    bad = pd.read_csv(ws["bronze"] / "fact_login.csv", dtype=str, keep_default_na=False)
    bad.loc[0, "EMP"] = "99999"                                       # a code the master does not have
    bad.to_csv(ws["bronze"] / "fact_login.csv", index=False)
    doc = yaml.safe_load(ws["schema"].read_text(encoding="utf-8"))
    doc["max_reject_rate"] = 0.5
    w.write_schema(doc, ws["schema"])
    assert w.cmd_build(Namespace(name="realshape", dry_run=False), ws) == 0
    assert len(pd.read_parquet(ws["silver"] / "fact_login.parquet")) == 299     # default: rejected

    doc["tables"]["fact_login"]["references"]["EMP"] = {"to": "dim_emp.EMP", "orphans": "keep"}
    w.write_schema(doc, ws["schema"])
    assert w.cmd_build(Namespace(name="realshape", dry_run=False), ws) == 0
    assert len(pd.read_parquet(ws["silver"] / "fact_login.parquet")) == 300     # kept, with a warning
    man = json.loads((ws["silver"] / "_manifest.json").read_text())
    assert "not found in dim_emp (kept" in json.dumps(man)


def test_schema_refuses_unknown_clean_and_orphans():
    base = {"tables": {"a": {"source": "a.csv", "key": "k", "columns": {"k": {"type": "str", "clean": "codes"}}},
                       "b": {"source": "b.csv", "columns": {"k": {"type": "str"}},
                             "references": {"k": {"to": "a.k", "orphans": "drop"}}}}}
    with pytest.raises(SystemExit) as e:
        engine.normalise(base)
    assert "clean must be code" in str(e.value) and "orphans must be keep or reject" in str(e.value)
