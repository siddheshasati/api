"""The daily run:  EXPAND -> MEASURE -> DETECT -> EXPLAIN -> SCORE -> STORE."""
from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import time
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from .config import Config, ConfigError, load
from .detectors import direction, is_change
from .explain import drivers as find_drivers, entity_deviation
from .fmt import fmt, fmt_change, render
from .measure import ROWS, TOTAL, Measurer, Measures
from .source import open_source
from .store import Store
from .validate import validate


MIN_DRIVER_PCT = 20       # a named driver explains at least this share of the gap ...
MIN_DRIVER_LIFT = 1.25    # ... and at least 1.25x its share of the base

# --------------------------------------------------------------------------- helpers
def volume_metric(cfg: Config, metric: str) -> str | None:
    m = cfg.metrics[metric]
    if m.get("volume"):
        return m["volume"]
    if "ratio" in m:
        return m["ratio"][1]
    return metric if m.get("unit") == "count" else None


def _num(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else float(x)


def _plain(v) -> str:
    """An x_ value from a plugin, as message text: whole numbers without decimals, others to one place."""
    if isinstance(v, str):
        return v
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    if np.isnan(f):
        return "n/a"
    return f"{int(f)}" if f == int(f) else f"{f:.1f}"


def _uid(*parts) -> str:
    return hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()[:16]


def entity_display(cfg: Config, et_name: str, name: str, label: str) -> str:
    kind = cfg.entity_types[et_name]["kind"]
    if kind == "tree":
        return f"{name} ({label})" if label else str(name)
    if kind == "attribute":
        return f"{name} ({et_name.replace('_', ' ')})"
    return str(name)


# --------------------------------------------------------------------------- detection
def detect_all(cfg: Config, meas: Measures, as_of: date,
               eligible: dict | None = None) -> tuple[pd.DataFrame, pd.DataFrame, set]:
    """Every rule in cfg.insights. `eligible`: filled with {rule id: {(entity type, entity id), ...}}, the entities
    each rule could judge (after its min_volume); shadow mode counts them."""
    cur = cfg.currency()
    ins_rows, drv_frames, evidence = [], [], set()
    for ins in cfg.insights:
        metric = ins["metric"]
        m = cfg.metrics[metric]
        det = cfg.detectors[ins["detector"]]
        params = ins.get("params") or {}
        vol = volume_metric(cfg, metric)
        for period in ins.get("periods", ["mtd"]):
            for et_name in ins["entities"]:
                tot = meas.table(cfg, period, et_name)
                if tot is None or metric not in tot or tot[metric].isna().all():
                    continue
                info = meas.entities[et_name].frame
                df = pd.DataFrame(index=tot.index)
                df["actual"] = tot[metric]
                df["prior"] = tot.get(f"{metric}__prior")
                df["volume"] = tot[vol] if vol else np.nan
                df["prior_volume"] = tot.get(f"{vol}__prior") if vol else np.nan
                df["peer_group"] = info["label"].reindex(df.index).fillna(et_name)
                df = df[df["actual"].notna()]
                mv = ins.get("min_volume")
                if mv and vol:
                    v = df["volume"]
                    if is_change(ins["detector"], cfg.detectors):
                        v = np.fmax(df["volume"], df["prior_volume"].fillna(0))
                    df = df[v >= mv]
                if eligible is not None:
                    eligible.setdefault(ins["id"], set()).update((et_name, i) for i in df.index)
                fired = det.detect(df, params)
                if fired.empty:
                    continue
                fired = fired.copy()
                for col in ("expected", "z", "peers_n", "change_pct"):    # plugins may leave these as None
                    fired[col] = pd.to_numeric(fired[col], errors="coerce") if col in fired else np.nan
                fired["direction"] = [direction(a, e, m.get("polarity", "neutral"))
                                      for a, e in zip(fired["actual"], fired["expected"])]
                fired = fired[fired["direction"] != "neutral"]
                if fired.empty:
                    continue
                fired["deviation"] = [entity_deviation(cfg, metric, tot.loc[i], e, ins["detector"])
                                      for i, e in zip(fired.index, fired["expected"])]
                drv = find_drivers(cfg, meas, ins, period, et_name, fired, top=int(ins.get("explain_top", 3)))

                # ---- score -------------------------------------------------
                exp = fired["expected"].replace(0, np.nan).abs()
                rel = ((fired["actual"] - fired["expected"]).abs() / exp).fillna(1.0)
                sev = np.minimum(1.0, rel / 0.5)
                sig = np.where(fired["z"].notna(), np.minimum(1.0, fired["z"].abs() / 4),
                               np.where(fired["volume"].notna(),
                                        np.minimum(1.0, np.log10(fired["volume"].fillna(0) + 1) / 3), 0.5))
                devabs = fired["deviation"].abs()
                mat = devabs / devabs.max() if devabs.max() > 0 else 0.0
                fired["severity"], fired["significance"], fired["materiality"] = sev, sig, mat
                fired["score"] = np.round(100 * (0.45 * sev + 0.30 * sig + 0.25 * mat)).astype(int)
                fired["rank_in_insight"] = fired["score"].rank(ascending=False, method="first").astype(int)
                cap = ins.get("max_per_entity_type")
                if cap:                                   # keep only the strongest N of this entity type
                    fired = fired[fired["rank_in_insight"] <= int(cap)]

                # ---- one row per insight -----------------------------------
                for eid, r in fired.iterrows():
                    uid = _uid(ins["id"], ins.get("version", 1), et_name, eid, period, as_of)
                    my_drv = drv[drv["entity_id"] == eid]
                    parts = m.get("ratio")
                    num_unit = cfg.metrics[parts[0]].get("unit", "number") if parts else m.get("unit")
                    den_unit = cfg.metrics[parts[1]].get("unit", "number") if parts else None
                    num_v = tot.at[eid, parts[0]] if parts else r["actual"]
                    den_v = tot.at[eid, parts[1]] if parts else None
                    name = info.at[eid, "entity_name"] if eid in info.index else eid
                    label = info.at[eid, "label"] if eid in info.index else ""
                    parent = info.at[eid, "parent_id"] if eid in info.index else None
                    texts = []
                    # name a driver only if it is concentrated: a big share of the deviation AND
                    # clearly more than its share of the business (so "the biggest channel" is not news)
                    for dim in ins.get("explain_by", []):
                        cand = my_drv[(my_drv["dimension"] == dim)
                                      & (my_drv["contribution_pct"] >= MIN_DRIVER_PCT)
                                      & ((my_drv["contribution_pct"] >= MIN_DRIVER_LIFT * my_drv["weight_pct"])
                                         | my_drv["weight_pct"].isna())]
                        if not cand.empty:
                            top = cand.iloc[0]
                            dl = cfg.dimensions[dim].get("label", dim)
                            w = f", {top['weight_pct']:.0f}% of the base" if pd.notna(top["weight_pct"]) else ""
                            texts.append(f"{dl} {top['member_name']} ({top['contribution_pct']:.0f}% of the gap{w})")
                        if len(texts) == 3:
                            break
                    values = {
                        "entity": entity_display(cfg, et_name, name, label), "entity_name": name,
                        "label": label, "entity_type": et_name, "metric": cfg.metric_label(metric),
                        "period": cfg.periods.get(period, {}).get("label", period),
                        "actual": fmt(r["actual"], m.get("unit"), cur),
                        "expected": fmt(r["expected"], m.get("unit"), cur),
                        "num": fmt(num_v, num_unit, cur), "den": fmt(den_v, den_unit, cur) if parts else "",
                        "gap_abs": fmt(abs(r["deviation"]), num_unit, cur),
                        "change_pct": fmt_change(r.get("change_pct")),
                        "z": f"{r['z']:.1f}" if pd.notna(r.get("z")) else "n/a",
                        "peers_n": f"{int(r['peers_n'])}" if pd.notna(r.get("peers_n")) else "n/a",
                        "peer_group": r["peer_group"],
                        "drivers": "; ".join(texts) if texts else "spread across the business in line with size",
                        "prior": fmt(r.get("prior"), m.get("unit"), cur) if pd.notna(r.get("prior")) else "n/a",
                    }
                    extra = {k: r[k] for k in fired.columns if k.startswith("x_")}   # from plugin detectors
                    values.update({k: _plain(v) for k, v in extra.items()})
                    facts = {k: _num(v) for k, v in {
                        "actual": r["actual"], "expected": r["expected"], "prior": r.get("prior"),
                        "num": num_v, "den": den_v, "volume": r.get("volume"), "deviation": r["deviation"],
                        "z": r.get("z"), "peers_n": r.get("peers_n"), "change_pct": r.get("change_pct")}.items()}
                    facts.update({k: (_num(v) if not isinstance(v, str) else v) for k, v in extra.items()})
                    facts.update({"peer_group": r["peer_group"], "params": params,
                                  "drivers": my_drv[["dimension", "member_name", "contribution_pct", "weight_pct"]]
                                  .round(1).to_dict("records")})
                    ins_rows.append({
                        "insight_uid": uid, "as_of_date": as_of, "insight_id": ins["id"],
                        "insight_version": int(ins.get("version", 1)), "title": ins.get("title", ins["id"]),
                        "detector": ins["detector"], "period": period, "entity_type": et_name,
                        "entity_id": eid, "entity_name": name, "label": label, "parent_id": parent,
                        "metric": metric, "direction": r["direction"], "actual": _num(r["actual"]),
                        "expected": _num(r["expected"]), "deviation": _num(r["deviation"]),
                        "change_pct": _num(r.get("change_pct")), "z": _num(r.get("z")),
                        "peers_n": None if pd.isna(r.get("peers_n")) else int(r["peers_n"]),
                        "volume": _num(r.get("volume")), "severity": float(r["severity"]),
                        "significance": float(r["significance"]), "materiality": float(r["materiality"]),
                        "score": int(r["score"]), "rank_in_insight": int(r["rank_in_insight"]),
                        "message": render(ins.get("message", "{entity}: {metric} {actual} vs {expected}."), values),
                        "facts_json": json.dumps(facts, default=str),
                        "cooldown_days": int(ins.get("cooldown_days", 7)),
                    })
                    if not my_drv.empty:
                        drv_frames.append(my_drv.assign(insight_uid=uid, as_of_date=as_of))
                    for dim in ins.get("explain_by", []):
                        evidence.add((period, et_name, dim, eid, metric))
    insights = pd.DataFrame(ins_rows)
    drivers = pd.concat(drv_frames, ignore_index=True) if drv_frames else pd.DataFrame()
    return insights, drivers, evidence


# --------------------------------------------------------------------------- snapshot
def _long(cfg: Config, t: pd.DataFrame, metrics: list[str], meta: dict) -> pd.DataFrame:
    parts = []
    idx = t.index
    ent = idx.get_level_values(0) if isinstance(idx, pd.MultiIndex) else idx
    mem = idx.get_level_values(1).astype(str) if isinstance(idx, pd.MultiIndex) else [TOTAL] * len(idx)
    for metric in metrics:
        if metric not in t:
            continue
        m = cfg.metrics[metric]
        num, den = m.get("ratio", (None, None))
        g = lambda c: t[c].to_numpy() if c and c in t else np.full(len(t), np.nan)  # noqa: E731
        parts.append(pd.DataFrame({
            **meta, "entity_id": ent, "member": mem, "metric": metric,
            "value": g(metric), "num": g(num), "den": g(den),
            "prior_value": g(f"{metric}__prior"), "prior_num": g(num and f"{num}__prior"),
            "prior_den": g(den and f"{den}__prior"),
        }))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def build_snapshot(cfg: Config, meas: Measures, as_of: date, evidence: set) -> pd.DataFrame:
    metrics = [k for k in cfg.metrics if k != ROWS]
    parts = []
    for period in cfg.periods:
        for et_name in cfg.entity_types:
            t = meas.table(cfg, period, et_name)
            if t is not None:
                parts.append(_long(cfg, t, metrics, {"as_of_date": as_of, "period": period,
                                                     "entity_type": et_name, "dimension": TOTAL}))
    # breakdown rows only where they are evidence for an insight
    by_key: dict[tuple, set] = {}
    for period, et_name, dim, eid, metric in evidence:
        by_key.setdefault((period, et_name, dim, metric), set()).add(eid)
    for (period, et_name, dim, metric), ids in by_key.items():
        t = meas.table(cfg, period, et_name, dim)
        if t is None:
            continue
        t = t[t.index.get_level_values(0).isin(ids)]
        m = cfg.metrics[metric]
        parts.append(_long(cfg, t, [metric], {"as_of_date": as_of, "period": period,
                                              "entity_type": et_name, "dimension": dim}))
    snap = pd.concat([p for p in parts if not p.empty], ignore_index=True)
    return snap.drop_duplicates(subset=["period", "entity_type", "entity_id", "dimension", "member", "metric"])


# --------------------------------------------------------------------------- main
class AfterDataError(ConfigError):
    """DS-DATES (2026-12-31): a run asked for a date after the last date in the data. Not the configuration's fault,
    so it never triggers the fallback to the last good version (or a rollback)."""


def after_data_message(as_of, last) -> str:
    return (f"the data ends on {last}, so a run for {as_of} would compare days with no data against the same days "
            f"last month, and every unit would look like a drop. Run without a date (the latest date in the data), or "
            f"with a date up to {last}. To run anyway: --allow-after-data")


def run(config_dir=None, as_of: date | str | None = None, store: Store | None = None,
        log=print, shadow: bool = True, allow_after_data: bool = False) -> dict:
    """One run. With an adopted config folder it uses the active approved version; if that fails, the run is tried
    again with the last good version and, when that works, the failed version is rolled back automatically
    (dsc/active_config.py). A successful run makes its version the last good one."""
    from . import active_config
    cfg = load(config_dir)
    try:
        out = _run(cfg, as_of, store, log, shadow, allow_after_data)
    except AfterDataError:
        raise                                               # DS-DATES: the date, not the configuration
    except Exception as e:
        alt = last_good_instead(cfg)
        if alt is None:
            raise
        log(f"  the run failed with config version {cfg.version} ({str(e)[:200]}); "
            f"trying the last good version {alt.version}")
        try:
            out = _run(alt, as_of, store, log, shadow, allow_after_data)
        except Exception:
            raise e from None                           # not the configuration: report the first failure
        active_config.rollback(cfg.config_dir, cfg.version, f"run failed: {str(e)[:250]}")
        log(f"  ROLLED BACK: config version {cfg.version} failed and version {alt.version} is active again; "
            "see the console's Configuration page")
        out["rolled_back"] = {"failed": cfg.version, "active": alt.version, "error": str(e)[:500]}
        return out
    active_config.mark_good(cfg.config_dir, cfg.version)
    return out


def last_good_instead(cfg: Config) -> Config | None:
    """The last good approved version of cfg's folder, when cfg is a different (newer) approved version."""
    from . import active_config
    if cfg.version is None:
        return None
    p, _ = active_config.pointer(cfg.config_dir)
    good = (p or {}).get("last_good")
    if not isinstance(good, int) or good == cfg.version:
        return None
    try:
        return load(cfg.config_dir, version=good)
    except ConfigError:
        return None


def rule_status(ins: dict) -> str:
    """live (the default), shadow (judged, seen only in the console) or off."""
    return ins.get("status") or "live"


def shadow_settings(cfg: Config) -> dict:
    """source.yaml `shadow: {runs: 7, min_eligible: 5}`; a rule's own `shadow_runs` overrides runs."""
    s = cfg.source.get("shadow") or {}
    return {"runs": int(s.get("runs", 7)), "min_eligible": int(s.get("min_eligible", 5))}


def judge_shadow(cfg: Config, meas: Measures, as_of: date, store: Store, run_id: str,
                 log) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Every rule in shadow mode, one at a time: an error in one is recorded against it and never stops the run.
    A daily run counts for a rule when it judged at least min_eligible entities, ran without error and is not
    earlier than a date already counted for that rule version."""
    rules = [i for i in cfg.insights if rule_status(i) == "shadow"]
    if not rules:
        return pd.DataFrame(), pd.DataFrame()
    st = shadow_settings(cfg)
    try:
        done = store.shadow_counted(str(as_of))
    except Exception:                                   # noqa: BLE001 - an old store: nothing counted yet
        done = pd.DataFrame(columns=["insight_id", "insight_version", "n", "last_date"])
    found, logged = [], []
    for ins in rules:
        v = int(ins.get("version", 1))
        row = {"run_id": run_id, "as_of_date": as_of, "insight_id": ins["id"], "insight_version": v,
               "n_eligible": 0, "n_fired": 0}
        try:
            seen: dict = {}
            hits, _, _ = detect_all(dataclasses.replace(cfg, insights=[ins]), meas, as_of, eligible=seen)
            row["n_eligible"] = len(seen.get(ins["id"], ()))
            row["n_fired"] = len(hits)
            if not hits.empty:
                found.append(hits.assign(run_id=run_id))
        except Exception as e:                          # noqa: BLE001 - recorded against the rule only
            row.update(counted=False, reason=f"error: {type(e).__name__}: {str(e)[:200]}")
            logged.append(row)
            log(f"  shadow     {ins['id']}: ERROR {str(e)[:150]} (not counted; live rules are not affected)")
            continue
        prev = done[(done["insight_id"] == ins["id"]) & (done["insight_version"] == v)]
        last = prev["last_date"].max() if len(prev) else None
        if row["n_eligible"] < st["min_eligible"]:
            row.update(counted=False, reason=f"too little data: {row['n_eligible']} entities could be judged, "
                                             f"fewer than {st['min_eligible']}")
        elif last is not None and pd.Timestamp(last).date() > as_of:
            row.update(counted=False, reason="an earlier date than one already counted")
        else:
            row.update(counted=True, reason="counted")
        logged.append(row)
        n = int(prev["n"].sum()) + (1 if row["counted"] else 0) if len(prev) else (1 if row["counted"] else 0)
        need = int(ins.get("shadow_runs") or st["runs"])
        log(f"  shadow     {ins['id']} v{v}: {row['n_fired']} would fire; "
            f"{'counted' if row['counted'] else 'not counted (' + row['reason'] + ')'}; {n} of {need} runs")
    cols = ["run_id", "as_of_date", "insight_id", "insight_version", "title", "period", "entity_type", "entity_id",
            "entity_name", "direction", "actual", "expected", "score", "message"]
    shadow_ins = pd.concat(found, ignore_index=True)[cols] if found else pd.DataFrame(columns=cols)
    return shadow_ins, pd.DataFrame(logged)


def _run(cfg: Config, as_of, store, log, shadow: bool = True, allow_after_data: bool = False) -> dict:
    t0 = time.perf_counter()
    started = datetime.now()
    errors, warns = validate(cfg)
    if errors:
        raise ConfigError("configuration has errors:\n  " + "\n  ".join(errors))
    own_store = store is None
    st = cfg.store_settings()
    store = store or Store(st, swap=True)             # a file store: written as a copy, swapped in at the end
    run_row = {"started_at": started, "config_hash": cfg.hash}
    src = None
    try:
        src = open_source(cfg).load()
        last = src.latest_date()                          # DS-DATES: on or before today
        as_of = pd.Timestamp(as_of).date() if as_of else last
        if as_of > last and not allow_after_data:
            raise AfterDataError(after_data_message(as_of, last))
        future = src.rows_after_today() if hasattr(src, "rows_after_today") else 0
        if future:
            log(f"  note: {future:,} rows of the main fact are dated after today; \"today\" in the data is {last}")
        run_row.update(as_of_date=as_of, run_id=f"{as_of:%Y%m%d}-{started:%H%M%S}")
        src.add_derived(as_of)
        fp = hashlib.sha1(json.dumps(src.fingerprint, sort_keys=True).encode()).hexdigest()[:12]
        log(f"as of {as_of}   config {cfg.hash}   data {fp}   engine {getattr(src, 'engine', 'pandas')}")

        empty = src.empty_facts()
        no_data_rules = []
        if empty:
            blank = [m for m in cfg.metrics if cfg.metric_facts(m) & set(empty)]
            no_data_rules = [i["id"] for i in cfg.insights if i["metric"] in blank]
            log(f"  no data    {', '.join(empty)} has no rows: {', '.join(blank)} stay blank; "
                f"{len(no_data_rules)} rule(s) skipped" + (f" ({', '.join(no_data_rules)})" if no_data_rules else ""))
        from .sql import measurer_for
        meas = measurer_for(cfg, src, as_of).run()
        n_ent = sum(len(e.frame) for e in meas.entities.values())
        log(f"  measured   {n_ent:,} entities, {len(cfg.metrics)} metrics, {len(cfg.periods)} periods")

        live = dataclasses.replace(cfg, insights=[i for i in cfg.insights if rule_status(i) == "live"])
        insights, drivers, evidence = detect_all(live, meas, as_of)
        snapshot = build_snapshot(cfg, meas, as_of, evidence)
        shadow_ins = shadow_log = None
        if shadow:                                    # a backfill doesn't judge shadow rules
            shadow_ins, shadow_log = judge_shadow(cfg, meas, as_of, store, run_row["run_id"], log)

        # novelty: was the same insight stored for the same entity within its cooldown?
        if not insights.empty:
            prev = store.previous_firings(str(as_of), int(insights["cooldown_days"].max()))
            is_new, first = [], []
            if not prev.empty:
                prev["as_of_date"] = pd.to_datetime(prev["as_of_date"]).dt.date
                prev["first_seen"] = pd.to_datetime(prev["first_seen"]).dt.date
                last = prev.sort_values("as_of_date").groupby(
                    ["insight_id", "entity_type", "entity_id", "period"]).last()
            for r in insights.itertuples():
                k = (r.insight_id, r.entity_type, r.entity_id, r.period)
                if not prev.empty and k in last.index and (as_of - last.at[k, "as_of_date"]).days <= r.cooldown_days:
                    is_new.append(False)
                    first.append(last.at[k, "first_seen"])
                else:
                    is_new.append(True)
                    first.append(as_of)
            insights["is_new"], insights["first_seen"] = is_new, first
            insights["run_id"] = run_row["run_id"]

        ents = pd.concat([e.frame.reset_index().assign(entity_type=k, as_of_date=as_of)
                          for k, e in meas.entities.items()], ignore_index=True)
        active = set(snapshot.loc[snapshot["dimension"] == TOTAL, "entity_id"])
        ents = ents[ents["entity_id"].isin(active) | (ents["entity_type"].map(
            lambda k: cfg.entity_types[k]["kind"]) == "tree")]

        run_row.update(finished_at=datetime.now(), status="ok", data_fingerprint=fp,
                       n_entities=len(ents), n_snapshot_rows=len(snapshot), n_insights=len(insights),
                       message=f"{len(warns)} config warnings"
                       + (f"; no rows in {', '.join(empty)} ({len(no_data_rules)} rules skipped)" if empty else ""))
        store.write_run(str(as_of), run_row, ents, snapshot, insights, drivers,
                        shadow_insights=shadow_ins, shadow_runs=shadow_log)
        bad = int((insights.get("direction") == "bad").sum()) if not insights.empty else 0
        log(f"  stored     {len(snapshot):,} metric values, {len(insights):,} insights "
            f"({bad} needing attention, {len(insights) - bad} going well), {len(drivers):,} drivers")
        secs = time.perf_counter() - t0
        from .sysinfo import peak_memory_mb, total_memory_mb
        peak, total = peak_memory_mb(), total_memory_mb()
        rows = {t: v.get("rows") for t, v in src.fingerprint.items()}
        log(f"  done in {secs:.1f}s -> {st['label'] if own_store else 'store'}"
            + (f"   (peak memory {peak / 1024:.1f} GB" + (f" of {total / 1024:.0f} GB" if total else "") + ")"
               if peak else ""))
        if peak and total and peak > 0.7 * total:
            log("  WARNING: this run used over 70% of this machine's memory. Use compute: {engine: duckdb} "
                "in source.yaml (and memory_limit) so the data is not held in memory.")
        if own_store:
            try:
                Path(st["folder"]).mkdir(parents=True, exist_ok=True)
                (Path(st["folder"]) / "last_run.json").write_text(json.dumps({
                    "as_of": str(as_of), "finished_at": datetime.now().isoformat(timespec="seconds"),
                    "engine": getattr(src, "engine", "pandas"), "seconds": round(secs, 1),
                    "peak_memory_mb": round(peak) if peak else None,
                    "machine_memory_mb": round(total) if total else None, "rows": rows}, indent=2),
                    encoding="utf-8")
            except OSError:
                pass
        return {"as_of": as_of, "run_id": run_row["run_id"], "insights": len(insights),
                "snapshot_rows": len(snapshot), "warnings": warns, "empty_facts": empty,
                "skipped_rules": no_data_rules}
    except Exception as e:
        run_row.update(finished_at=datetime.now(), status="failed", message=str(e)[:500])
        run_row.setdefault("as_of_date", as_of or date.today())
        run_row.setdefault("run_id", f"failed-{started:%Y%m%d%H%M%S}")
        try:
            store.log_failed_run(run_row)
        except Exception:
            pass
        raise
    finally:
        if src is not None:
            src.close()
        if own_store:
            store.close()
