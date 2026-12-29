"""DS-LINKS (2026-12-29): the console's Data model page. Everyone signed in sees how the tables link and why not,
and can check a link; only an owner saves relationships.yaml or starts a draft; the configuration in use is never
changed by the page."""
from __future__ import annotations

import time

import pytest
import yaml

from .asgi import Client
from .test_links import REL, make

PW = "Console12345"
H = {"X-DataSense-Console": "1"}


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    from dsc.onboard import draft, write
    tmp = tmp_path_factory.mktemp("dm")
    gold = make(tmp / "gold", False)
    ws = tmp / "workspaces" / "real"
    write(draft(gold, ws, "All India", main="fact_login", min_match=0.95), ws)      # no relationships.yaml yet
    settings = {"users_file": str(tmp / "users.yaml"), "activity_file": str(tmp / "activity.jsonl")}
    from console_api.app import create_app
    from console_api.users import Users
    users = Users(settings["users_file"])
    for name, role in (("ow", "owner"), ("vi", "viewer")):
        users.add(name, name.upper(), role, password=PW)
        users._change(name, lambda u, k: u[k].update(must_change=False))
    app = create_app(settings, spaces={"real": ws / "config"}, web_dir=tmp / "no_web")
    return {"app": app, "ws": ws}


def client(world, user):
    c = Client(world["app"])
    assert c.post("/api/v1/login", {"username": user, "password": PW}, headers=H).status_code == 200
    return c


def test_everyone_sees_links_and_reasons(world):
    c = client(world, "vi")
    r = c.get("/api/v1/ds/real/datamodel")
    assert r.status_code == 200, r.text
    m = r.json()
    assert m["main"] == "fact_login" and not m["relationships"]["saved"]
    assert {t["name"] for t in m["tables"]} >= {"fact_login", "dim_emp", "dim_product"}
    made = {x["from"] for x in m["made"]}
    assert "fact_login.PRODUCT_ID" in made                               # 97.1% > the draft's 95%
    chk = c.post("/api/v1/ds/real/datamodel/check", {"child": "fact_login.BRANCH_CODE",
                                                     "master": "dim_branch.BRANCH_CODE"}, headers=H).json()
    assert chk["ok"] and 0.96 < chk["found"] < 0.97
    bad = c.post("/api/v1/ds/real/datamodel/check", {"child": "fact_login.PT", "master": "dim_emp.EMP"},
                 headers=H).json()
    assert not bad["ok"]


def test_trying_a_file_saves_nothing_and_viewers_cannot_save(world):
    c = client(world, "vi")
    text = yaml.safe_dump(REL)
    m = c.post("/api/v1/ds/real/datamodel/try", {"text": text}, headers=H).json()
    assert m["relationships"]["trying"] and "dim_emp.MANAGER_EMP" in {x["from"] for x in m["made"]}
    assert not (world["ws"] / "relationships.yaml").exists()
    r = c.post("/api/v1/ds/real/datamodel/save", {"text": text}, headers=H)
    assert r.status_code == 403
    assert c.post("/api/v1/ds/real/datamodel/draft", headers=H).status_code == 403


def test_owner_saves_checked_files_only_and_keeps_the_old_one(world):
    c = client(world, "ow")
    before = {p.name: p.read_bytes() for p in (world["ws"] / "config").iterdir()}
    r = c.post("/api/v1/ds/real/datamodel/save", {"text": "links: {fact_login.EMP: dim_emp.NOPE}"}, headers=H)
    assert r.status_code == 400 and "dim_emp has no column NOPE" in r.json()["error"]["message"]
    assert c.post("/api/v1/ds/real/datamodel/save", {"text": yaml.safe_dump(REL)}, headers=H).status_code == 200
    again = c.post("/api/v1/ds/real/datamodel/save", {"text": yaml.safe_dump({**REL, "guess_others": False})},
                   headers=H).json()
    assert again["previous"] and "relationships_history" in again["previous"]
    saved = (world["ws"] / "relationships.yaml").read_text(encoding="utf-8")
    assert saved.startswith("# Saved in the console by ow") and saved.count("# Saved in the console") == 1
    assert {p.name: p.read_bytes() for p in (world["ws"] / "config").iterdir()} == before   # config untouched
    m = c.get("/api/v1/ds/real/datamodel").json()
    assert m["relationships"]["saved"] and "fact_persistency.PRODUCT_ID" not in {x["from"] for x in m["made"]}


def test_owner_drafts_into_a_separate_folder(world):
    c = client(world, "ow")
    c.post("/api/v1/ds/real/datamodel/save", {"text": yaml.safe_dump(REL)}, headers=H)
    before = {p.name: p.read_bytes() for p in (world["ws"] / "config").iterdir()}
    r = c.post("/api/v1/ds/real/datamodel/draft", headers=H)
    assert r.status_code == 200, r.text
    for _ in range(240):
        s = c.get("/api/v1/ds/real/datamodel/draft").json()
        if s["status"] != "running":
            break
        time.sleep(0.5)
    assert s["status"] == "finished", s["log"]
    draft = world["ws"].with_name("real_draft")
    assert (draft / "config" / "source.yaml").exists() and "declared in relationships.yaml" in s["review"]
    assert yaml.safe_load((draft / "config" / "source.yaml").read_text())["joins"]["fact_login.EMP"] == "dim_emp"
    assert {p.name: p.read_bytes() for p in (world["ws"] / "config").iterdir()} == before
