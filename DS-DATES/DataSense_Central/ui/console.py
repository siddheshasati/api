"""DataSense Central console - everything the console pages show or do, without any UI code.

Reads the insight store through short read-only connections (the daily run is never blocked).
Runs are started as a separate `python -m dsc run` process, so the console itself never writes
to the store. The rule lab previews on the latest data in memory and saves through the
validator, keeping a dated copy of the old file.
"""
from __future__ import annotations

import copy
import csv
import dataclasses
import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dsc.config import DEFAULT_CONFIG_DIR, FILES, Config, ConfigError, load   # noqa: E402
from dsc import io                                                          # noqa: E402
from dsc.fmt import fmt, fmt_change                                         # noqa: E402
from dsc.measure import Measurer                                            # noqa: E402
from dsc.periods import SUPPORTED as PERIODS                                # noqa: E402
from dsc.query import QueryEngine                                           # noqa: E402
from dsc.run import detect_all                                              # noqa: E402
from dsc.source import open_source                                          # noqa: E402
from dsc.sql import measurer_for                                            # noqa: E402
from dsc.validate import validate                                           # noqa: E402


class StoreBusy(RuntimeError):
    pass


@dataclasses.dataclass
class Job:
    kind: str
    label: str
    log_path: Path
    started: datetime
    proc: subprocess.Popen | None = None

    def status(self) -> str:
        if self.proc is None:
            return "unknown"
        rc = self.proc.poll()
        return "running" if rc is None else ("finished" if rc == 0 else f"failed (exit {rc})")

    def log(self, tail: int = 60) -> str:
        try:
            return "\n".join(self.log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-tail:])
        except FileNotFoundError:
            return ""


def kind_of():
    from dsc.config_kind import kind
    return kind()


class Conflict(Exception):
    """Someone else changed the configuration since this change was started."""


class Console:
    def __init__(self, config_dir=None):
        self.config_dir = Path(config_dir) if config_dir else DEFAULT_CONFIG_DIR
        self._qe = None
        self._meas_cache: dict = {}
        self.reload()

    def reload(self):
        self.cfg: Config = load(self.config_dir)
        from dsc.rdb import Reader
        from dsc.store import DDL
        st = self.cfg.store_settings()
        self.engine, self.path = st["kind"], st.get("path", st["label"])
        self._reader = Reader(st, DDL)
        self._qe = None

    @property
    def history_dir(self) -> Path:
        return self.config_dir / "_history"

    @property
    def logs_dir(self) -> Path:
        d = self.cfg.root / "logs"
        d.mkdir(parents=True, exist_ok=True)
        return d

    # ------------------------------------------------------------------ store reads
    def q(self, sql: str, params=()) -> pd.DataFrame:
        from dsc.rdb import Busy, NotFound
        if not self._reader.exists():
            raise StoreBusy(f"No insight store yet at {self.path}. Start a run on the Runs page.")
        try:
            return self._reader.q(sql, params)
        except NotFound as e:
            raise StoreBusy(f"No insight store yet at {self.path}. Start a run on the Runs page.") from e
        except Busy as e:
            raise StoreBusy(f"A run is writing to the insight store; try again in a minute ({e})") from e

    def f(self, value, metric: str) -> str:
        return fmt(value, self.cfg.metrics.get(metric, {}).get("unit", "number"), self.cfg.currency())

    def label(self, metric: str) -> str:
        return self.cfg.metrics.get(metric, {}).get("label", metric)

    # ================================================================== 1. RUNS
    def runs(self, limit: int = 100) -> pd.DataFrame:
        r = self.q("SELECT run_id, as_of_date, status, started_at, finished_at, n_entities, n_snapshot_rows, "
                   "n_insights, config_hash, data_fingerprint, message FROM dsc_run ORDER BY started_at DESC "
                   f"LIMIT {int(limit)}")
        if len(r):
            dur = pd.to_datetime(r.finished_at) - pd.to_datetime(r.started_at)
            r.insert(4, "seconds", dur.dt.total_seconds().round(1))
        return r

    def dates(self) -> list[str]:
        d = self.q("SELECT DISTINCT as_of_date FROM dsc_insight ORDER BY as_of_date DESC")
        return [str(pd.Timestamp(x).date()) for x in d.as_of_date]

    def latest_date(self) -> str | None:
        d = self.dates()
        return d[0] if d else None

    def run_summary(self, as_of: str) -> dict:
        ins = self.q("SELECT insight_id, entity_type, direction, is_new FROM dsc_insight WHERE as_of_date = {date}",
                     [as_of])
        if ins.empty:
            return {"total": 0, "bad": 0, "good": 0, "new": 0, "by_insight": pd.DataFrame(),
                    "by_entity_type": pd.DataFrame()}
        by_ins = ins.pivot_table(index="insight_id", columns="direction", values="entity_type", aggfunc="count",
                                 fill_value=0)
        by_et = ins.pivot_table(index="entity_type", columns="direction", values="insight_id", aggfunc="count",
                                fill_value=0)
        return {"total": len(ins), "bad": int((ins.direction == "bad").sum()),
                "good": int((ins.direction == "good").sum()), "new": int(ins.is_new.astype(bool).sum()),
                "by_insight": by_ins.reset_index(), "by_entity_type": by_et.reset_index()}

    def _launch(self, kind: str, label: str, args: list[str], by: str | None = None) -> Job:
        running = self.running_job()
        if running:
            raise RuntimeError(f"A {running['label']} is already in progress (started {running['started']}).")
        ts = datetime.now()
        log = self.logs_dir / f"console_{kind}_{ts:%Y%m%d_%H%M%S}.log"
        status = self.logs_dir / "console_job.json"
        status.write_text(json.dumps({"kind": kind, "label": label, "log": str(log), "started": ts.isoformat(),
                                      "by": by}))
        fh = open(log, "w", encoding="utf-8")
        env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}
        proc = subprocess.Popen([sys.executable, "-m", "ui.runjob", str(status), "--config", str(self.config_dir)]
                                + args, cwd=str(ROOT), stdout=fh, stderr=subprocess.STDOUT, env=env)
        info = json.loads(status.read_text())
        info["pid"] = proc.pid
        status.write_text(json.dumps(info))
        return Job(kind, label, log, ts, proc)

    def last_job(self) -> dict | None:
        p = self.logs_dir / "console_job.json"
        return json.loads(p.read_text()) if p.exists() else None

    def running_job(self) -> dict | None:
        """The job started from the console, if it has not finished (and its process is alive)."""
        info = self.last_job()
        if not info or "exit" in info or "pid" not in info:
            return None
        pid = info["pid"]
        try:
            if sys.platform == "win32":
                out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True)
                alive = str(pid) in out.stdout
            else:
                os.kill(pid, 0)
                alive = True
        except (OSError, ProcessLookupError):
            alive = False
        return info if alive else None

    def job_log(self, tail: int = 80) -> str:
        info = self.last_job()
        if not info:
            return ""
        try:
            lines = Path(info["log"]).read_text(encoding="utf-8", errors="replace").splitlines()
            return "\n".join(lines[-tail:])
        except FileNotFoundError:
            return ""

    def data_last_date(self) -> str | None:
        """DS-DATES: the last date in the data (main fact, on or before today); None when it can't be read."""
        try:
            return str(self.qe.latest_date())
        except Exception:                                   # no data yet, a broken config: the page still opens
            return None

    def _after_data(self, day: str, allow: bool) -> None:
        last = self.data_last_date()
        if day and last and not allow and pd.Timestamp(day).date() > pd.Timestamp(last).date():
            from dsc.run import after_data_message
            raise ValueError(after_data_message(day, last).replace("--allow-after-data",
                                                                   "allow_after_data (API) or --allow-after-data"))

    def start_run(self, as_of: str | None = None, by: str | None = None, allow_after_data: bool = False) -> Job:
        self._after_data(as_of, allow_after_data)                    # DS-DATES
        args = ["run"] + (["--as-of", as_of] if as_of else []) + (["--allow-after-data"] if allow_after_data else [])
        return self._launch("run", f"run {as_of or 'latest date'}", args, by)

    def start_backfill(self, date_from: str, date_to: str, by: str | None = None,
                       allow_after_data: bool = False) -> Job:
        if pd.Timestamp(date_to) < pd.Timestamp(date_from):
            raise ValueError("the end date is before the start date")
        self._after_data(date_to, allow_after_data)                  # DS-DATES
        return self._launch("backfill", f"backfill {date_from} to {date_to}",
                            ["backfill", "--from", date_from, "--to", date_to]
                            + (["--allow-after-data"] if allow_after_data else []), by)

    # ================================================================== 2. INSIGHTS
    def insights(self, as_of: str, insight_ids=None, entity_types=None, direction=None, periods=None,
                 min_score: int = 0, only_new: bool = False, search: str = "") -> pd.DataFrame:
        df = self.q("SELECT insight_uid, insight_id, title, period, entity_type, entity_id, entity_name, label, "
                    "metric, direction, actual, expected, change_pct, z, score, rank_in_insight, is_new, first_seen, "
                    "message FROM dsc_insight WHERE as_of_date = {date} ORDER BY score DESC", [as_of])
        if insight_ids:
            df = df[df.insight_id.isin(insight_ids)]
        if entity_types:
            df = df[df.entity_type.isin(entity_types)]
        if direction in ("good", "bad"):
            df = df[df.direction == direction]
        if periods:
            df = df[df.period.isin(periods)]
        if min_score:
            df = df[df.score >= min_score]
        if only_new:
            df = df[df.is_new.astype(bool)]
        if search:
            s = search.lower()
            df = df[df.entity_name.astype(str).str.lower().str.contains(s, regex=False)
                    | df.entity_id.astype(str).str.lower().str.contains(s, regex=False)
                    | df.message.astype(str).str.lower().str.contains(s, regex=False)]
        return df.reset_index(drop=True)

    def insight(self, uid: str) -> dict:
        r = self.q("SELECT * FROM dsc_insight WHERE insight_uid = ?", [uid])
        if r.empty:
            raise KeyError(f"insight {uid} not found")
        row = r.iloc[0].to_dict()
        as_of = str(pd.Timestamp(row["as_of_date"]).date())
        drivers = self.q("SELECT dimension, member, member_name, member_value, contribution_pct, weight_pct, rank "
                         "FROM dsc_insight_driver WHERE insight_uid = ? ORDER BY dimension, rank", [uid])
        evidence = self.q("SELECT dimension, member, value, num, den, prior_value, prior_num, prior_den "
                          "FROM dsc_metric_snapshot WHERE as_of_date = {date} AND period = ? AND entity_type = ? "
                          "AND entity_id = ? AND metric = ? ORDER BY dimension, value",
                          [as_of, row["period"], row["entity_type"], row["entity_id"], row["metric"]])
        names = self.entity_names(as_of)
        if len(evidence):
            evidence.insert(2, "member_name", [names.get(m, m) if d == "reportees" else (m or "(total)")
                                               for d, m in zip(evidence.dimension, evidence.member)])
        facts = json.loads(row.get("facts_json") or "{}")
        definition = next((i for i in self.cfg.insights if i.get("id") == row["insight_id"]), None)
        return {"row": row, "drivers": drivers, "evidence": evidence, "facts": facts, "definition": definition,
                "metric_definition": self.cfg.metrics.get(row["metric"])}

    # ================================================================== 3. ENTITIES
    def entities(self, as_of: str) -> pd.DataFrame:
        e = self.q("SELECT entity_type, entity_id, entity_name, label, parent_id, depth FROM dsc_entity "
                   "WHERE as_of_date = {date}", [as_of])
        e["parent_id"] = e.parent_id.where(e.parent_id.notna(), None)
        return e

    def entity_names(self, as_of: str) -> dict:
        e = self.entities(as_of)
        return dict(zip(e.entity_id, e.entity_name))

    def entity_options(self, as_of: str, entity_type: str) -> pd.DataFrame:
        e = self.entities(as_of)
        e = e[e.entity_type == entity_type].copy()
        if self.cfg.entity_types.get(entity_type, {}).get("kind") == "tree":
            # depth-first order, so the list reads like the reporting line
            kids = e.groupby(e.parent_id.fillna("__root__"))["entity_id"].apply(list).to_dict()
            byid = e.set_index("entity_id")
            order, stack = [], sorted(kids.get("__root__", []), reverse=True)
            known = set(byid.index)
            stack += sorted([i for i in e.entity_id if byid.parent_id[i] not in known and byid.parent_id[i]],
                            reverse=True)
            seen = set()
            while stack:
                n = stack.pop()
                if n in seen:
                    continue
                seen.add(n)
                order.append(n)
                stack += sorted(kids.get(n, []), key=lambda k: byid.entity_name[k], reverse=True)
            e = byid.loc[order].reset_index()
            e["display"] = ["\u2003" * int(d) + ("└ " if d else "") + f"{n} ({lab})"
                            for d, n, lab in zip(e.depth, e.entity_name, e.label)]
        else:
            e = e.sort_values("entity_name")
            e["display"] = e.entity_name.astype(str)
        return e.reset_index(drop=True)

    def entity_view(self, as_of: str, entity_type: str, entity_id: str, period: str = "mtd") -> dict:
        e = self.entities(as_of)
        et = e[e.entity_type == entity_type].set_index("entity_id")
        me = et.loc[entity_id] if entity_id in et.index else None
        # breadcrumb: up the tree, or up `within` for places
        crumbs, cur_t, cur = [], entity_type, entity_id
        all_by = e.set_index(["entity_type", "entity_id"])
        for _ in range(30):
            if (cur_t, cur) not in all_by.index:
                break
            par = all_by.loc[(cur_t, cur)].parent_id
            if not par:
                break
            if self.cfg.entity_types[cur_t]["kind"] == "attribute":
                cur_t = self.cfg.entity_types[cur_t].get("within") or cur_t
            cur = par
            if (cur_t, cur) in all_by.index:
                crumbs.append(f"{all_by.loc[(cur_t, cur)].entity_name}")
        crumbs = list(reversed(crumbs))
        # children: tree children, or entity types sitting `within` this one
        if self.cfg.entity_types[entity_type]["kind"] == "tree":
            kids = e[(e.entity_type == entity_type) & (e.parent_id == entity_id)]
            child_type = entity_type
        else:
            child_type = next((t for t, x in self.cfg.entity_types.items() if x.get("within") == entity_type), None)
            kids = e[(e.entity_type == child_type) & (e.parent_id == entity_id)] if child_type else e.iloc[0:0]
        snap = self.q("SELECT metric, value, prior_value FROM dsc_metric_snapshot WHERE as_of_date = {date} AND "
                      "period = ? AND entity_type = ? AND entity_id = ? AND dimension = ''",
                      [as_of, period, entity_type, entity_id])
        card = pd.DataFrame({
            "Metric": [self.label(m) for m in snap.metric],
            "Value": [self.f(v, m) for v, m in zip(snap.value, snap.metric)],
            "Previous": [self.f(v, m) for v, m in zip(snap.prior_value, snap.metric)],
            "Change": [fmt_change((v - p) / abs(p) * 100) if pd.notna(v) and pd.notna(p) and p else ""
                       for v, p in zip(snap.value, snap.prior_value)]})
        order = {m: i for i, m in enumerate(self.cfg.metrics)}
        card = card.iloc[sorted(range(len(snap)), key=lambda i: order.get(snap.metric.iloc[i], 99))].reset_index(drop=True)
        children = pd.DataFrame()
        if len(kids):
            ins = self.q("SELECT entity_id, direction, COUNT(*) n FROM dsc_insight WHERE as_of_date = {date} AND "
                         "entity_type = ? GROUP BY entity_id, direction", [as_of, child_type])
            cnt = ins.pivot_table(index="entity_id", columns="direction", values="n", fill_value=0) if len(ins) \
                else pd.DataFrame()
            ks = self.q("SELECT entity_id, metric, value FROM dsc_metric_snapshot WHERE as_of_date = {date} AND "
                        "period = ? AND entity_type = ? AND dimension = ''", [as_of, period, child_type])
            ks = ks[ks.entity_id.isin(kids.entity_id)]
            show = [m for m in self.cfg.metrics if "ratio" in self.cfg.metrics[m]][:4]
            children = pd.DataFrame({"entity_id": kids.entity_id.values, "Name": kids.entity_name.values,
                                     "Label": kids.label.values})
            for m in show:
                v = ks[ks.metric == m].set_index("entity_id").value
                children[self.label(m)] = [self.f(v.get(i), m) for i in children.entity_id]
            for d in ("bad", "good"):
                children[f"Insights ({d})"] = [int(cnt[d].get(i, 0)) if d in cnt else 0 for i in children.entity_id]
            children = children.sort_values("Name").reset_index(drop=True)
        ins = self.insights(as_of, entity_types=[entity_type])
        ins = ins[ins.entity_id == entity_id]
        return {"name": me.entity_name if me is not None else entity_id, "label": me.label if me is not None else "",
                "breadcrumb": crumbs, "card": card, "children": children, "child_type": child_type,
                "insights": ins.reset_index(drop=True)}

    # ================================================================== 4. SCORECARD EXPLORER
    def snapshot_table(self, as_of: str, period: str, entity_type: str, metrics: list, labels=None,
                       sort_by: str | None = None, ascending: bool = False, show_prior: bool = True) -> pd.DataFrame:
        s = self.q("SELECT entity_id, metric, value, prior_value FROM dsc_metric_snapshot WHERE as_of_date = {date} "
                   "AND period = ? AND entity_type = ? AND dimension = ''", [as_of, period, entity_type])
        e = self.entities(as_of)
        e = e[e.entity_type == entity_type].set_index("entity_id")
        if labels:
            e = e[e.label.isin(labels)]
        s = s[s.entity_id.isin(e.index) & s.metric.isin(metrics)]
        val = s.pivot_table(index="entity_id", columns="metric", values="value", aggfunc="first")
        pri = s.pivot_table(index="entity_id", columns="metric", values="prior_value", aggfunc="first")
        out = pd.DataFrame(index=val.index)
        out.insert(0, "Name", e.entity_name.reindex(out.index))
        if self.cfg.entity_types[entity_type]["kind"] == "tree":
            out.insert(1, "Label", e.label.reindex(out.index))
        raw = {}
        for m in metrics:
            if m not in val:
                continue
            out[self.label(m)] = val[m]
            raw[self.label(m)] = m
            if show_prior:
                p = pri.get(m)
                out[f"{self.label(m)} · prev"] = p
                out[f"{self.label(m)} · change %"] = ((val[m] - p) / p.abs() * 100).where(p.abs() > 0)
        if sort_by and sort_by in val:
            order = val[sort_by].reindex(out.index).sort_values(ascending=ascending, na_position="last").index
            out = out.loc[order]
        out = out.reset_index().rename(columns={"entity_id": "ID"})
        return out

    # ================================================================== 5. CONFIGURATION
    def config_files(self) -> dict:
        """The five files in use: the active approved version once the folder is adopted."""
        d = self.cfg.files_dir or self.config_dir
        return {f: (d / f).read_text(encoding="utf-8") for f in FILES}

    def config_state(self) -> dict:
        """Which approved version is in use, files edited on disk but not in use, and alerts (fallbacks, rollbacks)."""
        from dsc import active_config as ac
        if not ac.adopted(self.config_dir):
            return {"adopted": False, "version": None}
        p, which = ac.pointer(self.config_dir)
        out = {"adopted": True, "version": self.cfg.version, "active": (p or {}).get("active"),
               "last_good": (p or {}).get("last_good"), "failed": (p or {}).get("failed") or [],
               "pointer": which or "unreadable", "alerts": ac.read_alerts(self.config_dir, 10), "pending": []}
        try:
            m = ac.manifest(self.config_dir, self.cfg.version) or {}
            for f in FILES:
                disk = self.config_dir / f
                if disk.exists() and ac.sha256(disk.read_bytes()) != m.get("files", {}).get(f):
                    out["pending"].append(f)
            out["approved_by"], out["approved_at"] = m.get("approved_by"), m.get("created")
        except OSError:
            pass
        return out

    def validation(self) -> tuple[list, list]:
        return validate(self.cfg)

    def coverage(self) -> pd.DataFrame:
        ets = list(self.cfg.entity_types)
        rows = []
        for i in self.cfg.insights:
            r = {"Insight": i.get("title", i["id"]), "ID": i["id"], "v": i.get("version", 1),
                 "Status": i.get("status") or "live",
                 "Metric": self.label(i["metric"]), "Detector": i["detector"],
                 "Periods": ", ".join(i.get("periods", ["mtd"]))}
            for et in ets:
                r[et] = "✓" if et in i.get("entities", []) else ""
            rows.append(r)
        return pd.DataFrame(rows)

    def metrics_table(self) -> pd.DataFrame:
        rows = []
        for m, md in self.cfg.metrics.items():
            if "ratio" in md:
                how = f"{md['ratio'][0]} / {md['ratio'][1]}" + (" × 100" if float(md.get("scale", 1)) == 100 else "")
            else:
                how = f"{md['agg']}({md.get('column', '') or '*'}) on {md['fact']}"
                if md.get("where"):
                    how += " where " + ", ".join(f"{k}={v}" for k, v in md["where"].items())
            rows.append({"Metric": m, "Label": md.get("label", m), "Definition": how, "Unit": md.get("unit", ""),
                         "Polarity": md.get("polarity", ""), "Comparable": bool(md.get("comparable", False)),
                         "Used by insights": ", ".join(i["id"] for i in self.cfg.insights if i["metric"] == m)})
        return pd.DataFrame(rows)

    def entities_table(self) -> pd.DataFrame:
        return pd.DataFrame([{"Entity type": n, "Kind": et["kind"],
                              "From": ", ".join(et.get("columns", [])) or (f"{et.get('table')} (parent "
                                                                          f"{et.get('parent')})" if et["kind"] == "tree"
                                                                          else "everything"),
                              "Within": et.get("within", ""), "Breakdowns": ", ".join(et.get("dimensions", []))}
                             for n, et in self.cfg.entity_types.items()])

    def data_files(self) -> pd.DataFrame:
        rows = []
        for t, spec in self.cfg.tables.items():
            p = self.cfg.table_path(t)
            ok = io.exists(p)
            rows.append({"Table": t, "File": str(p), "Exists": ok, "Type": "fact" if "date" in spec else "dimension",
                         "Size (MB)": io.size_mb(p) if ok else None,
                         "Modified": datetime.fromtimestamp(io.stamp(p)).strftime("%Y-%m-%d %H:%M")
                         if ok else None})
        return pd.DataFrame(rows)

    # ================================================================== 6. RULE LAB
    # Every change to insights.yaml goes through _write_rules: checked like a run, kept in _history/, logged in
    # changes.csv and, on an adopted folder, made a new approved version by the safety core. New rules start in
    # shadow mode, copies start switched off, and only an owner's approval takes a rule from shadow mode to live.
    def rule(self, insight_id: str) -> dict:
        r = next((i for i in self.cfg.insights if i["id"] == insight_id), None)
        if r is None:
            raise ValueError(f"no rule '{insight_id}'")
        return r

    def insight_yaml(self, insight_id: str) -> str:
        return yaml.safe_dump(self.rule(insight_id), sort_keys=False, allow_unicode=True, default_flow_style=None,
                              width=110)

    def parse_definition(self, insight_id: str, text: str) -> dict:
        try:
            d = yaml.safe_load(text)
        except yaml.YAMLError as e:
            raise ValueError(f"not valid YAML: {e}") from e
        if not isinstance(d, dict):
            raise ValueError("the definition must be a YAML mapping (key: value lines)")
        d["id"] = insight_id                                   # the id cannot change here
        return d

    def _cfg_with(self, insight_id: str, definition: dict) -> Config:
        if any(i["id"] == insight_id for i in self.cfg.insights):
            ins = [copy.deepcopy(definition) if i["id"] == insight_id else i for i in self.cfg.insights]
        else:                                                  # a new rule
            ins = list(self.cfg.insights) + [copy.deepcopy(definition)]
        return dataclasses.replace(self.cfg, insights=ins)

    def check_definition(self, insight_id: str, definition: dict) -> list[str]:
        errors, _ = validate(self._cfg_with(insight_id, definition))
        return [e for e in errors if f"'{insight_id}'" in e or "insights.yaml" not in e]

    def _measures(self, as_of: date):
        src_stamp = tuple((t, io.stamp(self.cfg.table_path(t))) for t in self.cfg.tables)
        raw = self.cfg.raw
        cfg_stamp = json.dumps([raw[f] for f in FILES if f != "insights.yaml"], sort_keys=True, default=str)
        key = (str(as_of), src_stamp, hash(cfg_stamp))
        if key not in self._meas_cache:
            src = open_source(self.cfg).load().add_derived(as_of)
            try:
                self._meas_cache = {key: measurer_for(self.cfg, src, as_of).run()}
            finally:
                src.close()
        return self._meas_cache[key]

    def preview(self, insight_id: str, definition: dict, as_of: str | None = None) -> dict:
        """Run the current and the proposed definition of one rule on the same data, in memory. A new rule has
        no current definition. `share`: the part of the entities it could judge that it would fire for."""
        errors = self.check_definition(insight_id, definition)
        if errors:
            return {"errors": errors}
        if as_of is None:
            as_of = self.latest_date() or str(self.qe.latest_date())
        as_of_d = pd.Timestamp(as_of).date()
        meas = self._measures(as_of_d)
        current = next((i for i in self.cfg.insights if i["id"] == insight_id), None)
        judged: dict = {}

        def hits(defn, seen=None):
            if defn is None:
                ins = pd.DataFrame()
            else:
                ins, drv, _ = detect_all(dataclasses.replace(self.cfg, insights=[copy.deepcopy(defn)]), meas,
                                         as_of_d, eligible=seen)
            if ins.empty:
                return pd.DataFrame(columns=["key", "period", "entity_type", "entity_id", "entity_name", "label",
                                             "direction", "actual", "expected", "score", "message"])
            ins["key"] = ins.period + "|" + ins.entity_type + "|" + ins.entity_id.astype(str)
            return ins[["key", "period", "entity_type", "entity_id", "entity_name", "label", "direction", "actual",
                        "expected", "score", "message"]]
        cur, new = hits(current), hits(definition, judged)
        appear = new[~new.key.isin(cur.key)]
        gone = cur[~cur.key.isin(new.key)]
        both = new[new.key.isin(cur.key)]
        count = lambda d: d.groupby(["entity_type", "direction"]).size().rename("n").reset_index()  # noqa: E731
        summary = count(cur).merge(count(new), on=["entity_type", "direction"], how="outer",
                                   suffixes=(" now", " proposed")).fillna(0)
        for c in ("n now", "n proposed"):
            summary[c] = summary[c].astype(int)
        summary["change"] = summary["n proposed"] - summary["n now"]
        n_judged = len(judged.get(insight_id, ()))
        fired = new[["entity_type", "entity_id"]].drop_duplicates().shape[0]
        return {"errors": [], "as_of": as_of, "current": cur, "proposed": new, "appear": appear, "disappear": gone,
                "unchanged": both, "summary": summary.rename(columns={"n now": "now", "n proposed": "proposed"}),
                "judged": n_judged, "share": (fired / n_judged) if n_judged else 0.0, "is_new": current is None}

    # ------------------------------------------------------------------ writing rules
    def _write_rules(self, items: list[dict], author: str, reason: str, base: str | None = None,
                     approved_by: str | None = None, approval_mode: str = "console_editor") -> int | None:
        """insights.yaml with `items` as its rules. `base`: the config hash the change was made on; if the
        configuration changed since (someone else saved), nothing is written and the author starts again.
        Returns the new approved version (adopted folders), else None."""
        if not (author or "").strip() or not (reason or "").strip():
            raise ValueError("give your name and a reason for the change")
        self.reload()
        if base is not None and base != self.cfg.hash:
            raise Conflict("the rules were changed by someone else since you opened them: reload, then make "
                           "your change again")
        path = self.config_dir / "insights.yaml"
        old_text = ((self.cfg.files_dir or self.config_dir) / "insights.yaml").read_text(encoding="utf-8")
        header = []
        for line in old_text.splitlines():                      # keep the explanatory comments at the top
            if line.strip().startswith("insights:"):
                break
            header.append(line)
        body = yaml.safe_dump({"insights": items}, sort_keys=False, allow_unicode=True, default_flow_style=None,
                              width=4096)
        body = body.replace("\n- id:", "\n\n- id:")
        new_text = "\n".join(header) + "\n" + body
        errors, _ = validate(dataclasses.replace(self.cfg, insights=items))
        if errors:
            raise ConfigError("not saved:\n" + "\n".join(errors))
        self.history_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        backup = self.history_dir / f"insights_{stamp}.yaml"
        from dsc import active_config as ac
        approved = None
        if ac.adopted(self.config_dir):
            # an adopted folder: the change becomes a new approved version (checked again by the safety core);
            # other files, and hand edits waiting on disk, are not taken in
            from dsc.config_kind import core, kind
            try:
                dc = core()
            except RuntimeError as e:
                raise ConfigError(str(e)) from e
            try:
                approved = dc.change(self.config_dir, kind(), {"insights.yaml": new_text.encode("utf-8")},
                                     by=author, reason=reason, approved_by=approved_by or author,
                                     approval_mode=approval_mode, base=self.cfg.version)
            except dc.Conflict as e:
                raise Conflict(str(e)) from e
            except dc.CheckFailed as e:
                raise ConfigError("not saved:\n" + "\n".join(e.problems)) from e
            except (dc.ConfigCoreError, TimeoutError) as e:
                raise ConfigError(f"not saved: {e}") from e
            backup.write_text(old_text, encoding="utf-8")
            self.reload()
        else:
            backup.write_text(old_text, encoding="utf-8")
            tmp = path.with_suffix(".yaml.tmp")
            tmp.write_text(new_text, encoding="utf-8")
            tmp.replace(path)
            try:
                self.reload()
                errs, _ = validate(self.cfg)
                if errs:
                    raise ConfigError("\n".join(errs))
            except Exception:
                path.write_text(old_text, encoding="utf-8")         # put the old file back
                self.reload()
                raise
        self._backup = backup
        return approved["version"] if approved else None

    def _log_change(self, author: str, insight_id: str, before: dict | None, after: dict | None, reason: str):
        log = self.history_dir / "changes.csv"
        new_file = not log.exists()
        with open(log, "a", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            if new_file:
                w.writerow(["time", "author", "insight", "from_version", "to_version", "reason", "backup",
                            "before", "after"])
            w.writerow([datetime.now().isoformat(timespec="seconds"), author, insight_id,
                        (before or {}).get("version", ""), (after or {}).get("version", ""), reason,
                        self._backup.name, json.dumps(before, default=str) if before else "",
                        json.dumps(after, default=str) if after else ""])

    def save_definition(self, insight_id: str, definition: dict, author: str, reason: str,
                        base: str | None = None) -> dict:
        """A changed rule: version + 1, same status (a rule in shadow mode starts counting again)."""
        if not author.strip() or not reason.strip():
            raise ValueError("give your name and a reason for the change")
        current = self.rule(insight_id)
        new = copy.deepcopy(definition)
        new["id"] = insight_id
        new.pop("status", None)
        if current.get("status"):
            new["status"] = current["status"]                    # status changes through its own buttons
        if {k: v for k, v in new.items() if k != "version"} == {k: v for k, v in current.items() if k != "version"}:
            raise ValueError("nothing changed")
        new["version"] = int(current.get("version", 1)) + 1
        errors = self.check_definition(insight_id, new)
        if errors:
            raise ConfigError("not saved:\n" + "\n".join(errors))
        items = [new if i["id"] == insight_id else i for i in self.cfg.insights]
        cv = self._write_rules(items, author, reason, base)
        self._log_change(author, insight_id, current, new, reason)
        return {"version": new["version"], "backup": str(self._backup), "config_version": cv}

    NEW_RULE_NEEDS = ("min_volume", "cooldown_days")

    def new_rule_template(self, metric: str | None = None, detector: str | None = None) -> str:
        """A starting definition for a new rule: the settings of an existing rule with the same detector (and the
        same metric, when there is one); its params are a starting point to adjust for this metric."""
        metric = metric if metric in self.cfg.metrics else next(iter(self.cfg.metrics), "")
        detector = detector if detector in self.cfg.detectors else next(iter(self.cfg.detectors), "")
        same = [i for i in self.cfg.insights if i.get("detector") == detector]
        like = next((i for i in same if i.get("metric") == metric), None) or (same[0] if same else {})
        own = like.get("metric") == metric                      # its message and volume fit this metric too
        d = {"title": f"New rule on {self.label(metric)}" if metric else "New rule", "metric": metric,
             "detector": detector, "params": copy.deepcopy(like.get("params") or {}),
             "entities": list(like.get("entities") or list(self.cfg.entity_types)[:1]),
             "periods": list(like.get("periods") or ["mtd"]),
             "min_volume": like.get("min_volume", 1) if own else 1, "cooldown_days": like.get("cooldown_days", 14),
             "message": like.get("message") if own and like.get("message")
             else "{entity}: {metric} is {actual} against {expected} expected."}
        return yaml.safe_dump(d, sort_keys=False, allow_unicode=True, default_flow_style=None, width=110)

    @staticmethod
    def check_new_id(insight_id: str, taken) -> str:
        import re
        rid = (insight_id or "").strip()
        if not re.fullmatch(r"[a-z][a-z0-9_]{2,59}", rid):
            raise ValueError("the id: 3-60 lower-case letters, digits or _, starting with a letter")
        if rid in taken:
            raise ValueError(f"'{rid}' is already a rule id")
        return rid

    def create_rule(self, insight_id: str, definition: dict, author: str, reason: str,
                    base: str | None = None) -> dict:
        """A new rule. It starts in shadow mode: judged on every daily run, seen only here, live only after an
        owner approves it."""
        rid = self.check_new_id(insight_id, {i["id"] for i in self.cfg.insights})
        d = {k: v for k, v in copy.deepcopy(definition).items() if k not in ("id", "version", "status")}
        missing = [k for k in self.NEW_RULE_NEEDS if d.get(k) in (None, "")]
        if missing:
            raise ValueError(f"a new rule needs {' and '.join(missing)}")
        new = {"id": rid, "version": 1, "status": "shadow", **d}
        errors = self.check_definition(rid, new)
        if errors:
            raise ConfigError("not saved:\n" + "\n".join(errors))
        cv = self._write_rules(list(self.cfg.insights) + [new], author, reason, base)
        self._log_change(author, rid, None, new, reason)
        return {"id": rid, "version": 1, "status": "shadow", "backup": str(self._backup), "config_version": cv}

    def duplicate_rule(self, insight_id: str, new_id: str, title: str, author: str, reason: str,
                       base: str | None = None) -> dict:
        """A copy of a rule under a new id, switched off: start its shadow mode when it is ready."""
        src = self.rule(insight_id)
        rid = self.check_new_id(new_id, {i["id"] for i in self.cfg.insights})
        new = {**copy.deepcopy(src), "id": rid, "version": 1, "status": "off",
               "title": (title or "").strip() or f"{src.get('title', insight_id)} (copy)"}
        new.pop("shadow_runs", None)
        for k in self.NEW_RULE_NEEDS:
            new.setdefault(k, 1 if k == "min_volume" else 14)
        cv = self._write_rules(list(self.cfg.insights) + [new], author, reason, base)
        self._log_change(author, rid, None, new, reason)
        return {"id": rid, "version": 1, "status": "off", "backup": str(self._backup), "config_version": cv}

    def set_status(self, insight_id: str, status: str, author: str, reason: str, base: str | None = None) -> dict:
        """Switch a rule off, or start shadow mode for a rule that is off. Going live is an owner's approval
        (request_go_live / approve), never this."""
        current = self.rule(insight_id)
        now = current.get("status") or "live"
        if status not in ("off", "shadow"):
            raise ValueError("a rule goes live only through an owner's approval of its shadow mode")
        if status == now:
            raise ValueError(f"the rule is already {now}")
        if status == "shadow" and now != "off":
            raise ValueError("only a rule that is switched off can start shadow mode")
        new = {**copy.deepcopy(current), "status": status, "version": int(current.get("version", 1)) + 1}
        new.pop("shadow_runs", None)
        items = [new if i["id"] == insight_id else i for i in self.cfg.insights]
        cv = self._write_rules(items, author, reason, base)
        self._log_change(author, insight_id, current, new, reason)
        return {"id": insight_id, "version": new["version"], "status": status, "backup": str(self._backup),
                "config_version": cv}

    # ------------------------------------------------------------------ shadow mode
    def shadow_needed(self, rule: dict) -> int:
        from dsc.run import shadow_settings
        return int(rule.get("shadow_runs") or shadow_settings(self.cfg)["runs"])

    def _shadow_rows(self) -> pd.DataFrame:
        try:
            return self.q("SELECT run_id, as_of_date, insight_id, insight_version, counted, reason, n_eligible, "
                          "n_fired FROM dsc_shadow_run")
        except Exception:                                      # noqa: BLE001 - no store or no runs yet
            return pd.DataFrame(columns=["run_id", "as_of_date", "insight_id", "insight_version", "counted",
                                         "reason", "n_eligible", "n_fired"])

    def shadow_counts(self) -> dict:
        """{rule id: counted daily runs of its current version} for the rules in shadow mode."""
        rows = self._shadow_rows()
        out = {}
        for r in self.cfg.insights:
            if (r.get("status") or "live") != "shadow":
                continue
            mine = rows[(rows["insight_id"] == r["id"]) & (rows["insight_version"] == int(r.get("version", 1)))]
            out[r["id"]] = int(mine.loc[mine["counted"].astype(bool), "as_of_date"].nunique()) if len(mine) else 0
        return out

    def shadow_review(self, insight_id: str, sample: int = 25) -> dict:
        """What an owner looks at before approving: runs counted (and why others weren't), what it would say."""
        r = self.rule(insight_id)
        v = int(r.get("version", 1))
        rows = self._shadow_rows()
        mine = rows[(rows["insight_id"] == insight_id) & (rows["insight_version"] == v)].copy()
        if len(mine):
            mine["as_of_date"] = pd.to_datetime(mine["as_of_date"]).dt.strftime("%Y-%m-%d")
            mine["counted"] = mine["counted"].astype(bool)
            mine = mine.sort_values("as_of_date", ascending=False)
        counted = int(mine.loc[mine["counted"], "as_of_date"].nunique()) if len(mine) else 0
        try:
            hits = self.q("SELECT as_of_date, period, entity_type, entity_id, entity_name, direction, score, "
                          "message FROM dsc_shadow_insight WHERE insight_id = ? AND insight_version = ? "
                          "ORDER BY as_of_date DESC, score DESC", [insight_id, v])
        except Exception:                                      # noqa: BLE001
            hits = pd.DataFrame()
        per_run = mine[["as_of_date", "counted", "reason", "n_eligible", "n_fired"]] if len(mine) else \
            pd.DataFrame(columns=["as_of_date", "counted", "reason", "n_eligible", "n_fired"])
        need = self.shadow_needed(r)
        return {"id": insight_id, "version": v, "status": r.get("status") or "live", "counted": counted,
                "needed": need, "ready": (r.get("status") == "shadow" and counted >= need),
                "runs": per_run, "fired_per_run": float(mine["n_fired"].mean()) if len(mine) else 0.0,
                "sample": hits.head(sample) if len(hits) else hits}

    # ------------------------------------------------------------------ going live: an owner's approval
    def _core(self):
        from dsc import active_config as ac
        if not ac.adopted(self.config_dir):
            raise ValueError("approvals need an adopted configuration: python -m dsc --config <folder> config adopt")
        from dsc.config_kind import core
        try:
            return core()
        except RuntimeError as e:
            raise ConfigError(str(e)) from e

    def request_go_live(self, insight_id: str, author: str, reason: str) -> dict:
        dc = self._core()
        self.reload()
        rv = self.shadow_review(insight_id)
        if rv["status"] != "shadow":
            raise ValueError("only a rule in shadow mode can ask to go live")
        if not rv["ready"]:
            raise ValueError(f"shadow mode is not finished: {rv['counted']} of {rv['needed']} daily runs counted")
        try:
            return dc.request(self.config_dir, {"op": "go_live", "rule": insight_id, "version": rv["version"]},
                              by=author, reason=reason, summary=f"{self.rule(insight_id).get('title', insight_id)} "
                              f"({insight_id} v{rv['version']}): from shadow mode to live", base=self.cfg.version)
        except dc.ConfigCoreError as e:
            raise ValueError(str(e)) from e

    def requests(self) -> list[dict]:
        from dsc import active_config as ac
        if not ac.adopted(self.config_dir):
            return []
        return list(reversed(self._core().requests(self.config_dir)))

    # ------------------------------------------------------------------ definitions: metrics, dimensions, ...
    @property
    def definitions(self):
        from .definitions import Definitions
        return Definitions(self)

    def propose(self, action: dict, author: str, reason: str, role: str) -> dict:
        """Send a change of definitions for an owner's approval (ui/definitions.py): checked now, and again when
        approved. Editors propose new metrics; owners propose any change, which another owner approves (or, with a
        single owner, they approve their own with a confirmation)."""
        dc = self._core()
        self.reload()
        d = self.definitions
        d.check_op(action, role)
        if action["op"] == "replace_file":
            action = {**action, "base": self.cfg.version}
        problems = d.problems(action)
        if not problems and action["op"] == "add_metric":
            v = d.metric_values(action["id"], action["definition"])
            if v["empty"]:
                problems = ["it is empty or zero in every period on the latest data: check its column and filter"]
        if problems:
            raise ConfigError("not sent:\n" + "\n".join(problems))
        try:
            return dc.request(self.config_dir, action, by=author, reason=reason, summary=d.summary(action),
                              base=self.cfg.version)
        except dc.ConfigCoreError as e:
            raise ValueError(str(e)) from e

    def request_preview(self, request_id: str) -> dict:
        """What an owner looks at before approving a definition change: a new metric's values, the changed file."""
        dc = self._core()
        r = dc.get_request(self.config_dir, request_id)
        act = r.get("action") or {}
        out = {"op": act.get("op"), "summary": r.get("summary", ""), "problems": [], "values": None, "diff": ""}
        if r.get("state") == "pending" and act.get("op") not in (None, "go_live"):
            out["problems"] = self.definitions.problems(act)
        if act.get("op") == "add_metric" and not out["problems"]:
            out["values"] = self.definitions.metric_values(act["id"], act["definition"])
        if act.get("op") not in (None, "go_live"):
            import difflib
            try:
                new = self.definitions.apply(act)
                old = self.definitions.texts()
                lines = []
                for name, data in new.items():
                    lines += difflib.unified_diff(old.get(name, "").splitlines(), data.decode("utf-8").splitlines(),
                                                  f"{name} (now)", f"{name} (after)", lineterm="", n=1)
                out["diff"] = "\n".join(lines)[:20000]
            except Exception as e:                             # noqa: BLE001 - shown as a problem instead
                out["problems"] = out["problems"] or [f"the change could not be made: {e}"]
        return out

    def approve(self, request_id: str, approver: str, owners: list[str], confirm: str = "") -> dict:
        """An owner approves a waiting request. A different owner when there are two or more active owners; a single
        owner may approve their own, after typing its subject (the rule or item id) to confirm. The approval mode
        is recorded with the new version."""
        dc = self._core()
        r = dc.get_request(self.config_dir, request_id)
        if r.get("state") != "pending":
            raise ValueError(f"this request is already {r.get('state')}")
        try:
            mode = dc.approval_mode(r["author"], approver, owners, "owner")
        except dc.ConfigCoreError as e:
            raise PermissionError(str(e)) from e
        act = r.get("action") or {}
        subject = self.definitions.subject(act)
        if mode.startswith("self_") and (confirm or "").strip() != subject:
            raise ValueError(f"you are the only owner, approving your own request: type {subject} to confirm")
        if act.get("op") != "go_live":
            return self._approve_definition(dc, r, act, approver, mode)
        rid = act["rule"]
        self.reload()
        cur = next((i for i in self.cfg.insights if i["id"] == rid), None)
        if cur is None or (cur.get("status") or "live") != "shadow" or int(cur.get("version", 1)) != act["version"]:
            dc.close_request(self.config_dir, request_id, "stale", by=approver,
                             note="the rule changed since the request; it must finish shadow mode again")
            raise ValueError("the rule changed since this request was made, so it was closed: it must finish "
                             "shadow mode again")
        new = {**copy.deepcopy(cur), "status": "live"}                     # the definition that was tested
        new.pop("shadow_runs", None)
        items = [new if i["id"] == rid else i for i in self.cfg.insights]
        reason = f"went live: approved by {approver} ({mode}); asked by {r['author']}: {r.get('reason', '')}"
        cv = self._write_rules(items, r["author"], reason[:480], approved_by=approver, approval_mode=mode)
        self._log_change(approver, rid, cur, new, reason[:480])
        dc.close_request(self.config_dir, request_id, "approved", by=approver, approval_mode=mode, version=cv)
        return {"id": rid, "status": "live", "approval_mode": mode, "config_version": cv}

    def _approve_definition(self, dc, r: dict, act: dict, approver: str, mode: str) -> dict:
        self.reload()
        d = self.definitions
        if act.get("op") == "replace_file" and act.get("base") != self.cfg.version:
            dc.close_request(self.config_dir, r["id"], "stale", by=approver,
                             note="the configuration changed since the file was edited")
            raise ValueError("the configuration changed since this file was edited, so the request was closed: "
                             "edit the file again from the current version")
        problems = d.problems(act)
        if problems:
            dc.close_request(self.config_dir, r["id"], "stale", by=approver, note="; ".join(problems)[:400])
            raise ValueError("this change no longer fits the configuration, so the request was closed:\n"
                             + "\n".join(problems))
        reason = f"{r.get('summary', '')}: approved by {approver} ({mode}); asked by {r['author']}: {r.get('reason', '')}"
        try:
            out = dc.change(self.config_dir, kind_of(), d.apply(act), by=r["author"], reason=reason[:480],
                            approved_by=approver, approval_mode=mode, base=self.cfg.version)
        except dc.CheckFailed as e:
            raise ConfigError("not approved:\n" + "\n".join(e.problems)) from e
        except (dc.ConfigCoreError, TimeoutError) as e:
            raise ConfigError(f"not approved: {e}") from e
        dc.close_request(self.config_dir, r["id"], "approved", by=approver, approval_mode=mode,
                         version=out["version"])
        self.reload()
        return {"id": d.subject(act), "status": "approved", "approval_mode": mode, "config_version": out["version"]}

    def reject(self, request_id: str, by: str, note: str, is_owner: bool) -> dict:
        """An owner rejects, or the person who asked withdraws."""
        dc = self._core()
        r = dc.get_request(self.config_dir, request_id)
        if r.get("state") != "pending":
            raise ValueError(f"this request is already {r.get('state')}")
        if by == r.get("author"):
            return dc.close_request(self.config_dir, request_id, "withdrawn", by=by, note=note)
        if not is_owner:
            raise PermissionError("only an owner, or the person who asked, can close this request")
        if len((note or "").strip()) < 3:
            raise ValueError("say why it is rejected")
        return dc.close_request(self.config_dir, request_id, "rejected", by=by, note=note)

    def extend_shadow(self, insight_id: str, more_runs: int, by: str, reason: str) -> dict:
        """An owner keeps a rule in shadow mode for more daily runs (the runs counted so far still count)."""
        cur = self.rule(insight_id)
        if (cur.get("status") or "live") != "shadow":
            raise ValueError("only a rule in shadow mode can be extended")
        if not 1 <= int(more_runs) <= 60:
            raise ValueError("extend by 1 to 60 daily runs")
        new = {**copy.deepcopy(cur), "shadow_runs": self.shadow_needed(cur) + int(more_runs)}
        items = [new if i["id"] == insight_id else i for i in self.cfg.insights]
        cv = self._write_rules(items, by, reason, approved_by=by, approval_mode="owner")
        self._log_change(by, insight_id, cur, new, reason)
        return {"id": insight_id, "shadow_runs": new["shadow_runs"], "config_version": cv}

    def version_history(self) -> pd.DataFrame:
        """Every approved version, newest first: what changed (the files that differ from the version before), who
        made it, who approved it and how, and why. The same record as `config history`, whatever made the version
        (the Rule lab, Change definitions, config submit, a restore). Empty when the folder is not adopted."""
        from dsc import active_config as ac
        cols = ["version", "time", "event", "files_changed", "made_by", "approved_by", "approval_mode", "reason",
                "sealed"]
        if not ac.adopted(self.config_dir):
            return pd.DataFrame(columns=cols)
        rows, before = [], {}
        for v in ac.versions(self.config_dir):
            m = ac.manifest(self.config_dir, v) or {}
            files = m.get("files") or {}
            if not isinstance(files, dict):
                files = {}
            changed = sorted(f for f in set(files) | set(before) if files.get(f) != before.get(f)
                             and f != "contract.yaml")             # derived from the others: not a change itself
            ok, why = ac.verify(self.config_dir, v)
            rows.append({"version": v, "time": str(m.get("created") or "").replace("T", " "),
                         "event": m.get("event") or "", "files_changed": ", ".join(changed) if before else "all (first)",
                         "made_by": m.get("author") or "", "approved_by": m.get("approved_by") or "",
                         "approval_mode": m.get("approval_mode") or "", "reason": m.get("reason") or "",
                         "sealed": "ok" if ok else f"NOT OK: {why}"})
            before = files
        return pd.DataFrame(rows[::-1], columns=cols)

    def change_history(self) -> pd.DataFrame:
        p = self.history_dir / "changes.csv"
        return pd.read_csv(p) if p.exists() else pd.DataFrame()

    # ================================================================== 7. QUERY PLAYGROUND
    @property
    def qe(self) -> QueryEngine:
        if self._qe is None:
            self._qe = QueryEngine(self.config_dir)
        return self._qe

    def filterable(self) -> dict:
        """dimension -> label, for dimensions with a column (usable as filters and breakdowns)."""
        return {d: s.get("label", d) for d, s in self.cfg.dimensions.items() if "column" in s}

    def dimension_values(self, dim: str) -> list:
        d = self.cfg.dimensions.get(dim, {})
        if "column" not in d:
            return []
        t, c = d["column"].split(".", 1)
        return self.qe.source().values(t, c)

    def run_query(self, metrics, by=(), filters=None, entity=None, period="mtd", start=None, end=None,
                  time_grain=None, top=None):
        r = self.qe.query(metrics, by=list(by), filters=filters or None, entity=entity,
                          period=None if (start or end) else period, start=start, end=end,
                          time_grain=time_grain, top=top)
        table = r.data.copy()
        for c in list(table.columns):
            base = c.split("__")[0]
            if base in self.cfg.metrics:
                if c.endswith("__change_pct"):
                    table[c] = [fmt_change(v) for v in table[c]]
                else:
                    table[c] = [self.f(v, base) for v in table[c]]
                nice = self.label(base) + (" · prev" if c.endswith("__prior") else
                                           " · change" if c.endswith("__change_pct") else "")
                table = table.rename(columns={c: nice})
        return r, table
