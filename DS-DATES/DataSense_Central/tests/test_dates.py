"""DS-DATES (2026-12-31): runs never go past the data, and future-dated rows don't move "today". The main fact is
still the one with the most rows (main: in relationships.yaml names another); a future-dated main fact is pointed
out. The rules read only dates, row counts and today's date: no dataset is named."""
from __future__ import annotations

import datetime as dt
from argparse import Namespace

import pandas as pd
import pytest
import yaml

from dsc.config import load
from dsc.onboard import draft, load_tables, structure, write
from dsc.run import AfterDataError, run
from dsc.source import open_source
from dsc.store import Store

from .asgi import Client
from .test_links import REL, make

TODAY = dt.date.today()


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    d = make(tmp_path_factory.mktemp("dates") / "gold", False)
    # the logins end before today, whatever day the tests run; persistency runs two years ahead of today
    f = pd.read_parquet(d / "fact_login.parquet")
    f["LOGIN_DATE"] = f["LOGIN_DATE"] - (f["LOGIN_DATE"].max() - pd.Timestamp(TODAY - dt.timedelta(days=10)))
    f.to_parquet(d / "fact_login.parquet")
    p = pd.read_parquet(d / "fact_persistency.parquet")
    p["DUE_DATE"] = p["DUE_DATE"] - (p["DUE_DATE"].max() - pd.Timestamp(TODAY + dt.timedelta(days=640)))
    p.to_parquet(d / "fact_persistency.parquet")
    return d


def test_the_main_fact_rule_is_unchanged_and_a_future_dated_one_is_pointed_out(gold):
    st = structure(load_tables(gold))
    assert st["main"].name == "fact_persistency"            # the most rows, as before
    assert any("fact_persistency` has" in n and "it is the main fact" in n and "set main:" in n
               for n in st["main_notes"])
    st = structure(load_tables(gold), {"main": "fact_login"})
    assert st["main"].name == "fact_login"                  # named in relationships.yaml
    assert not any("it is the main fact" in n for n in st["main_notes"])


@pytest.mark.parametrize("engine", ["pandas", "duckdb"])
def test_today_is_the_latest_date_on_or_before_today(gold, tmp_path, engine):
    pytest.importorskip("duckdb") if engine == "duckdb" else None
    ws = tmp_path / "ws"
    write(draft(gold, ws, "All", relationships={**REL, "main": "fact_persistency"}), ws)
    src_yaml = ws / "config" / "source.yaml"
    doc = yaml.safe_load(src_yaml.read_text(encoding="utf-8"))
    doc["compute"] = {"engine": engine}
    src_yaml.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    src = open_source(load(ws / "config")).load()
    last = src.latest_date()
    assert last <= TODAY
    assert src.rows_after_today() > 0


def test_a_run_after_the_data_is_refused_and_never_rolls_back(gold, tmp_path, capsys):
    from dsc.__main__ import cmd_backfill, cmd_config
    ws = tmp_path / "ws"
    write(draft(gold, ws, "All", relationships=REL), ws)
    cfg_dir = ws / "config"
    assert cmd_config(Namespace(config=str(cfg_dir), action="adopt", by="tester", reason="test")) == 0
    pointer = (ws / "config.approved" / "ACTIVE.yaml").read_text(encoding="utf-8")
    last = TODAY - dt.timedelta(days=10)
    store = Store("sqlite", str(tmp_path / "s.sqlite"))
    with pytest.raises(AfterDataError, match=f"the data ends on {last}"):
        run(str(cfg_dir), last + dt.timedelta(days=5), store=store, log=lambda *a: None)
    assert (ws / "config.approved" / "ACTIVE.yaml").read_text(encoding="utf-8") == pointer   # nothing rolled back
    out = run(str(cfg_dir), last, store=store, log=lambda *a: None)                  # the last date: fine
    assert str(out["as_of"]) == str(last)
    run(str(cfg_dir), last + dt.timedelta(days=2), store=store, log=lambda *a: None, allow_after_data=True)
    with pytest.raises(AfterDataError, match="a backfill up to"):
        cmd_backfill(Namespace(config=str(cfg_dir), date_from=str(last), date_to=str(last + dt.timedelta(days=3)),
                               allow_after_data=False))


def test_the_console_refuses_and_shows_the_last_date(gold, tmp_path):
    from console_api.app import create_app
    from console_api.users import Users
    ws = tmp_path / "workspaces" / "real"
    write(draft(gold, ws, "All", relationships=REL), ws)
    users = Users(str(tmp_path / "users.yaml"))
    users.add("ow", "OW", "owner", password="Console12345")
    users._change("ow", lambda u, k: u[k].update(must_change=False))
    app = create_app({"users_file": str(tmp_path / "users.yaml"), "activity_file": str(tmp_path / "a.jsonl")},
                     spaces={"real": ws / "config"}, web_dir=tmp_path / "web")
    c = Client(app)
    h = {"X-DataSense-Console": "1"}
    assert c.post("/api/v1/login", {"username": "ow", "password": "Console12345"}, headers=h).status_code == 200
    last = str(TODAY - dt.timedelta(days=10))
    assert c.get("/api/v1/ds/real/runs").json()["data_last_date"] == last
    r = c.post("/api/v1/ds/real/runs", {"as_of": str(TODAY)}, headers=h)
    assert r.status_code == 400 and f"the data ends on {last}" in r.json()["error"]["message"]
    r = c.post("/api/v1/ds/real/backfill", {"date_from": last, "date_to": str(TODAY)}, headers=h)
    assert r.status_code == 400
