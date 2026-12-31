"""The console's Data model page (DS-LINKS, 2026-12-29): how a dataset's tables link, why a link is not made, a
check of any proposed link, and relationships.yaml edited and saved by an owner.

What it reads: the dataset's gold folder (source.yaml data_dir) and <workspace>/relationships.yaml.
What it writes: only <workspace>/relationships.yaml (the old one kept in relationships_history/), and, when asked, a
draft in a separate folder <workspace>_draft by running the setup assistant there. The configuration in use
(config/, its approved versions) is never touched here: a draft becomes live only through the usual steps.

Profiling a large gold folder takes a while (up to 1,000,000 rows a table are read), so the tables are read once and
kept until a file in the folder changes or the page asks to read them again.
"""
from __future__ import annotations

import copy
import shutil
import subprocess
import sys
import threading
from datetime import datetime
from pathlib import Path

from dsc import links as lk
from dsc.onboard import Table, load_tables, structure

ROOT = Path(__file__).resolve().parents[1]                          # DataSense_Central
_cache: dict = {}
_lock = threading.Lock()
_jobs: dict = {}


def _signature(folder: Path) -> tuple:
    try:
        return tuple(sorted((p.name, p.stat().st_mtime_ns) for p in folder.iterdir()))
    except FileNotFoundError:
        return ()


def _tables(folder: Path, refresh: bool = False) -> list[Table]:
    """Fresh Table objects (structure() sets keys and roles on them) over data read once and kept."""
    folder = Path(folder).resolve()
    sig = _signature(folder)
    with _lock:
        hit = _cache.get(str(folder))
        if refresh or not hit or hit["sig"] != sig:
            loaded = load_tables(folder)
            hit = {"sig": sig, "at": datetime.now().isoformat(timespec="seconds"),
                   "tables": [(t.name, t.file, t.df, t.cols, t.sampled) for t in loaded]}
            _cache[str(folder)] = hit
    return [Table(n, f, df, copy.deepcopy(cols), sampled=s) for n, f, df, cols, s in hit["tables"]], hit["at"]


class DataModel:
    def __init__(self, console):
        self.c = console
        self.workspace = Path(console.config_dir).resolve().parent
        self.rel_path = self.workspace / lk.REL_FILE
        self.draft_dir = self.workspace.with_name(self.workspace.name + "_draft")

    @property
    def data_dir(self) -> Path:
        return Path(self.c.cfg.data_dir()).resolve()

    def rel_text(self) -> str:
        return self.rel_path.read_text(encoding="utf-8") if self.rel_path.exists() else ""

    # ------------------------------------------------------------------ the page
    def model(self, text: str | None = None, refresh: bool = False) -> dict:
        """Tables, links made, near-misses with reasons, keys, the main fact. `text` = relationships.yaml to try
        (the saved one when None); nothing is saved."""
        if not self.data_dir.is_dir():
            raise ValueError(f"the data folder in source.yaml does not exist: {self.data_dir}")
        tables, read_at = _tables(self.data_dir, refresh)
        src = self.rel_text() if text is None else text
        from_config = text is None and not src.strip()
        if from_config:                                   # nothing saved yet: start from the configuration in use
            src = self.from_config()
        rel = lk.parse(src) if src.strip() else None
        st = structure(tables, rel)
        out = {"data_dir": str(self.data_dir), "read_at": read_at, "relationships": {
                   "text": src, "saved": self.rel_path.exists(), "file": str(self.rel_path),
                   "trying": text is not None, "from_config": from_config, "doc": rel or {}},
               "main": st["main"].name if st["main"] else None, "main_problem": st["main_problem"],
               "problems": st["problems"], "notes": st["main_notes"] + st["link_notes"], "min_match": st["min_match"],
               "made": st["link_report"]["made"], "refused": st["link_report"]["refused"],
               "keys": st["link_report"]["keys"], "tables": []}
        if from_config:                                   # these links are the configuration's, not a person's file
            for x in out["made"]:
                x["source"] = "in use" if x["source"] == "declared" else x["source"]
        for t in tables:
            out["tables"].append({
                "name": t.name, "file": t.file, "rows": int(len(t.df)), "sampled": t.sampled, "role": t.role,
                "key": t.key, "date": t.date, "monthly": t.monthly,
                "columns": [{"name": c, "kind": col.kind, "filled": round(1 - col.nulls, 4), "distinct": col.distinct}
                            for c, col in t.cols.items()]})
        out["draft"] = self.draft_state()
        return out

    def from_config(self) -> str:
        """relationships.yaml written from the configuration in use: its main fact, joins and reporting lines."""
        import yaml
        cfg = self.c.cfg
        src = cfg.source or {}
        tables = src.get("tables") or {}
        links = {}
        for child, parent in (src.get("joins") or {}).items():
            pt = parent if isinstance(parent, str) else None
            key = (tables.get(pt) or {}).get("key") if pt else None
            if pt and key:
                links[str(child)] = f"{pt}.{key}"
        tree = {e["table"]: e["parent"] for e in (cfg.entity_types or {}).values()
                if e.get("kind") == "tree" and e.get("table") and e.get("parent")}
        doc = {"main": src.get("primary_fact"), "links": links, "reporting_line": tree, "not_links": [],
               "guess_others": True}
        return (lk.TEMPLATE + "# Written from the configuration in use; nothing is saved until you save it.\n\n"
                + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=110))

    def check(self, child: str, parent: str) -> dict:
        tables, _ = _tables(self.data_dir)
        return lk.check_link({t.name: t for t in tables}, child, parent)

    def problems_of(self, text: str) -> list[str]:
        """Why this relationships.yaml can't be saved (empty: it can)."""
        try:
            rel = lk.parse(text)
        except ValueError as e:
            return [str(e)]
        tables, _ = _tables(self.data_dir)
        st = structure(tables, rel)
        return st["problems"] + ([st["main_problem"]] if st["main"] is None and st["main_problem"] else [])

    def save(self, text: str, by: str) -> dict:
        problems = self.problems_of(text)
        if problems:
            raise ValueError("not saved:\n" + "\n".join(problems))
        kept = None
        if self.rel_path.exists():
            hist = self.workspace / "relationships_history"
            hist.mkdir(exist_ok=True)
            kept = hist / f"relationships_{datetime.now():%Y%m%d_%H%M%S}.yaml"
            shutil.copy2(self.rel_path, kept)
        body = text if text.endswith("\n") else text + "\n"
        stamp = f"# Saved in the console by {by} on {datetime.now():%Y-%m-%d %H:%M}.\n"
        lines = [x for x in body.splitlines(keepends=True) if not x.startswith("# Saved in the console by ")]
        self.rel_path.write_text(stamp + "".join(lines), encoding="utf-8")
        return {"saved": str(self.rel_path), "previous": str(kept) if kept else None}

    # ------------------------------------------------------------------ a draft with these links
    def start_draft(self, by: str) -> dict:
        """The setup assistant, run in <workspace>_draft with the saved relationships.yaml and a preview. The
        configuration in use is not touched."""
        if not self.rel_path.exists():
            raise ValueError("save relationships.yaml first: the draft uses the saved file")
        key = str(self.workspace)
        job = _jobs.get(key)
        if job and job["proc"].poll() is None:
            raise ValueError("a draft is already being made")
        self.draft_dir.mkdir(parents=True, exist_ok=True)
        log = self.draft_dir / "draft.log"
        name = self.c.cfg.entity_types.get("company", {}).get("name") if hasattr(self.c.cfg, "entity_types") else None
        args = [sys.executable, "-m", "dsc", "onboard", "--data", str(self.data_dir), "--out", str(self.draft_dir),
                "--relationships", str(self.rel_path), "--preview", "--force"] + (["--name", name] if name else [])
        fh = log.open("w", encoding="utf-8")
        fh.write(f"Started by {by} at {datetime.now():%Y-%m-%d %H:%M:%S}\n")
        fh.flush()
        proc = subprocess.Popen(args, cwd=str(ROOT), stdout=fh, stderr=subprocess.STDOUT)
        _jobs[key] = {"proc": proc, "log": log, "started": datetime.now().isoformat(timespec="seconds"), "by": by}
        return self.draft_state()

    def draft_state(self) -> dict:
        job = _jobs.get(str(self.workspace))
        review = self.draft_dir / "REVIEW.md"
        out = {"folder": str(self.draft_dir), "exists": (self.draft_dir / "config").is_dir(), "status": "none",
               "log": "", "review": review.read_text(encoding="utf-8")[:20000] if review.exists() else "",
               "apply": (f"python -m dsc onboard --data \"{self.data_dir}\" --out \"{self.workspace}\" --force "
                         f"--preview   (then, if the configuration is adopted: python -m dsc --config "
                         f"\"{self.c.config_dir}\" config submit --by <you> --reason \"new links\")")}
        if job:
            rc = job["proc"].poll()
            out["status"] = "running" if rc is None else ("finished" if rc == 0 else f"failed (exit {rc})")
            out["started"], out["by"] = job["started"], job["by"]
            try:
                out["log"] = "\n".join(job["log"].read_text(encoding="utf-8", errors="replace").splitlines()[-40:])
            except FileNotFoundError:
                pass
        return out
