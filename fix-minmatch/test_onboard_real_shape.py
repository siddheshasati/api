"""DS-FIX-MINMATCH (2026-12-23): onboard on data shaped like a real DWH delivery.

- the largest dated table (persistency) has due dates two years ahead;
- a few product and branch codes in the logins are missing from the masters (97% / 96% of codes found);
- the employee master has blank codes, so it has no key.
Default settings pick the future-dated table; --main fact_login --min-match 0.95 drafts a valid config whose
preview finds insights as of the last login date.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from dsc.config import load
from dsc.onboard import draft, run_preview, write
from dsc.validate import validate


@pytest.fixture
def real_shape(tmp_path):
    r = np.random.default_rng(7)
    d = tmp_path / "gold"
    d.mkdir()
    prods = [f"P{i:03}" for i in range(100)]
    branches = [f"B{i:03}" for i in range(50)]
    pd.DataFrame({"P_PRODUCT_ID": prods, "PRODUCT_CATEGORY": r.choice(["TERM", "ULIP", "TRAD"], 100)}) \
        .to_parquet(d / "dim_product.parquet")
    pd.DataFrame({"BRANCH_CODE": branches, "REGION": [["North", "South", "East", "West"][i % 4] for i in range(50)]}) \
        .to_parquet(d / "dim_branch.parquet")
    emp = [f"E{i:04}" for i in range(300)]
    pd.DataFrame({"EMP_CODE": emp[:270] + [None] * 30, "DESIGNATION": r.choice(["SM", "RM"], 300)}) \
        .to_parquet(d / "dim_emp.parquet")
    n, last = 30_000, pd.Timestamp("2026-12-22")
    login = last - pd.to_timedelta(r.integers(0, 540, n), unit="D")
    prod_codes = prods + [f"OLD{i}" for i in range(3)]               # 100 of 103 codes found: 97.1%
    br_codes = branches + ["X1", "X2"]                               # 50 of 52: 96.2%
    f = pd.DataFrame({"POL_REF": [f"L{i}" for i in range(n)],
                      "PRODUCT_ID": r.choice(prod_codes, n), "BRANCH_CODE": r.choice(br_codes, n),
                      "LOGIN_DATE": login.normalize(),
                      "ANNUALISED_PREMIUM": r.integers(5_000, 200_000, n).astype(float)})
    west = f.BRANCH_CODE.isin(branches[3::4]) & (f.LOGIN_DATE >= "2026-12-01")
    f = f[~(west & (np.arange(n) % 5 != 0))]                          # planted: West falls 80% this month
    f.to_parquet(d / "fact_login.parquet")
    m = 90_000                                                        # the largest table, dated into 2028
    pd.DataFrame({"PERSISTENCY_ID": [f"Q{i}" for i in range(m)], "PRODUCT_ID": r.choice(prods, m),
                  "DUE_DATE": (last + pd.to_timedelta(r.integers(-400, 640, m), unit="D")).normalize(),
                  "DUE_PREMIUM": r.integers(5_000, 200_000, m).astype(float)}) \
        .to_parquet(d / "fact_persistency.parquet")
    return d


def test_default_settings_pick_the_future_dated_table(real_shape, tmp_path):
    result = draft(real_shape, tmp_path / "ws")                       # unchanged default behaviour
    assert result["review"]["main"] == "fact_persistency"
    assert "fact_login.PRODUCT_ID" not in result["review"]["joins"]


def test_main_and_min_match_draft_insights_on_the_login_table(real_shape, tmp_path):
    ws = tmp_path / "ws"
    result = draft(real_shape, ws, "All India", main="fact_login", min_match=0.95)
    r = result["review"]
    assert r["main"] == "fact_login"
    assert {"fact_login.PRODUCT_ID", "fact_login.BRANCH_CODE"} <= set(r["joins"])
    assert 0.95 < r["join_match"]["fact_login.BRANCH_CODE"] < 0.98
    assert result["files"]["source.yaml"]["primary_fact"] == "fact_login"
    write(result, ws)
    errors, _ = validate(load(ws / "config"))
    assert not errors, errors
    pv = run_preview(ws)
    assert pv["as_of"] == "2026-12-22"                                # the last login, not 2028
    assert any("West" in m for m in pv["top"]), pv                     # the planted drop is found
    assert "of its codes found" in (ws / "REVIEW.md").read_text(encoding="utf-8")


def test_main_must_be_a_linked_dated_table(real_shape, tmp_path):
    with pytest.raises(SystemExit, match="no date column"):
        draft(real_shape, tmp_path / "ws", main="dim_product")
    with pytest.raises(SystemExit, match="links to another"):
        draft(real_shape, tmp_path / "ws", main="fact_login")         # 97% needs --min-match below 0.97
    with pytest.raises(SystemExit, match="no such table"):
        draft(real_shape, tmp_path / "ws", main="fact_logins")
