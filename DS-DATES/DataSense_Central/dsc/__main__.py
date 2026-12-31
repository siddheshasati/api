"""Command line.

  python -m dsc validate                       check the configuration against the data
  python -m dsc run [--as-of 2026-10-31]       run for one date (default: latest date in the data)
  python -m dsc backfill --from D --to D       run for every date in a range
  python -m dsc show [--as-of D] [--type employee] [--entity ID] [--direction bad] [--top 20]
  python -m dsc explain <insight_uid>          one insight with its drivers and evidence
  python -m dsc scorecard --type region --entity East [--period mtd]

Add --config <folder> to use another configuration (another data set or domain).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

from .config import ConfigError, load
from .fmt import fmt
from .run import run
from .store import Store
from .validate import validate


def _store(cfg) -> Store:
    """For commands that only look (show, explain, scorecard): read-only, so a run can swap the file in."""
    st = cfg.store_settings()
    if "entry" not in st and not Path(st["path"]).exists():
        return Store(st)                                   # no store yet: an empty one ("no insights yet")
    return Store(st, read_only=True)


def _latest(store: Store) -> str | None:
    d = store.query("SELECT MAX(as_of_date) AS d FROM dsc_insight")["d"].iloc[0]
    return None if d is None else str(pd.Timestamp(d).date())


def cmd_onboard(args) -> int:
    """Draft a config for a new dataset: python -m dsc onboard --data <folder> --out <workspace folder>."""
    from pathlib import Path
    from .onboard import draft, run_preview, write
    out = Path(args.out)
    if (out / "config").exists() and not args.force:
        print(f"{out / 'config'} exists: use --force to replace it (your edits there would be lost).")
        return 1
    if args.min_match is not None and not 0.5 <= args.min_match <= 1:   # DS-FIX-MINMATCH
        print("--min-match must be between 0.5 and 1 (e.g. 0.95)")
        return 1
    from .links import REL_FILE, draft_text, load_file              # DS-LINKS: what a person declared
    rel_path = Path(args.relationships) if args.relationships else out / REL_FILE
    try:
        rel = None if args.no_relationships else load_file(rel_path)
    except ValueError as e:
        print(f"{rel_path}: {e}")
        return 1
    if rel is not None:
        print(f"  using {rel_path}: {len(rel.get('links') or {})} links, "
              f"{len(rel.get('reporting_line') or {})} reporting line(s) declared"
              + ("" if rel.get("guess_others", True) else "; nothing else is guessed"))
    elif args.relationships:
        print(f"{rel_path} not found")
        return 1
    result = draft(Path(args.data), out, args.name, args.fy_start, args.main, args.min_match, rel)
    print(f"  main fact: {result['review']['main']}")
    write(result, out)
    rep = result["review"]["link_report"]
    print(f"  links: {len(rep['made'])} made, {len(rep['refused'])} not made (reasons in REVIEW.md)"
          + (f"; tables with no key: {', '.join(k['table'] for k in rep['keys'] if not k['key'])}"
             if any(not k["key"] for k in rep["keys"]) else ""))
    if rel is None and not (out / REL_FILE).exists():
        (out / REL_FILE).write_text(draft_text(result["review"], result["review"]["main"]), encoding="utf-8")
        print(f"  wrote {out / REL_FILE}: confirm or change the links there; the next draft uses it as given")
    f = result["files"]
    print(f"Drafted {out / 'config'}: {len(f['entities.yaml']['entity_types'])} entity types, "
          f"{len(f['dimensions.yaml']['dimensions'])} dimensions, {len(f['metrics.yaml']['metrics'])} metrics, "
          f"{len(f['insights.yaml']['insights'])} insight rules")
    errors, warns = validate(load(out / "config"))
    for e in errors:
        print(f"  [ERROR] {e}")
    print(f"  {len(warns)} warning(s)" + ("" if errors else "; the draft is VALID"))
    if args.preview and not errors:
        pv = run_preview(out)
        write(result, out, pv)
        print(f"  preview: {pv['insights']} insights as of {pv['as_of']}")
        for m in pv["top"][:5]:
            print(f"    - {m[:150]}")
    print(f"Review {out / 'REVIEW.md'}, edit the YAML, then: python -m dsc --config {out / 'config'} run")
    return 1 if errors else 0


def cmd_links(args) -> int:
    """DS-LINKS: python -m dsc links --data <folder> [--relationships f] [--check child.col=master.col]."""
    from pathlib import Path
    from . import links as lk
    from .onboard import load_tables
    tables = load_tables(Path(args.data))
    by = {t.name: t for t in tables}
    if args.check:
        child, _, parent = args.check.partition("=")
        r = lk.check_link(by, child.strip(), parent.strip())
        print(f"{r['from']} -> {r['to']}: " + ("CAN BE USED" if r["ok"] else "CAN'T BE USED"))
        if "codes" in r:
            print(f"  {r['codes']:,} different codes; {r['found']:.1%} found in the master "
                  f"({r['found_after_cleanup']:.1%} after clean-up); {r['rows_found']:.1%} of filled rows found; "
                  f"{r['blank']:.1%} blank; types {' / '.join(r['types'])}")
            if r["missing_shapes"]:
                print("  shapes of the codes not found: " + ", ".join(f"{k} ({v})" for k, v in
                                                                     r["missing_shapes"].items()))
        for x in r["problems"]:
            print(f"  [PROBLEM] {x}")
        for x in r.get("warnings", []):
            print(f"  [NOTE] {x}")
        return 0 if r["ok"] else 1
    from .onboard import structure
    try:
        rel = lk.load_file(Path(args.relationships)) if args.relationships else None
    except ValueError as e:
        print(f"{args.relationships}: {e}")
        return 1
    st = structure(tables, rel, None, args.min_match)
    for x in st["problems"]:
        print(f"[PROBLEM] relationships.yaml: {x}")
    print(f"Main fact: {st['main'].name}" if st["main"] else f"[PROBLEM] {st['main_problem']}")
    for line in lk.lines(st["link_report"]):
        print(line)
    for n in st["link_notes"]:
        print(f"[NOTE] {n}")
    return 1 if st["problems"] or not st["main"] else 0


def cmd_archive_store(args) -> int:
    """Move the insight store aside (nothing is deleted), e.g. after the data was switched between synthetic
    and real, so insights from the old data are not mixed with the new. The next run starts a new store."""
    from datetime import datetime
    from pathlib import Path
    cfg = load(args.config)
    st = cfg.store_settings()
    if "path" not in st:
        print(f"The insight store is in a database ({st['label']}), not a file: archive it with that database's "
              f"own backup, or point store: at a new schema.")
        return 1
    path = Path(st["path"])
    files = [p for p in (path, path.with_name(path.name + ".wal")) if p.exists()]
    if not files:
        print(f"No insight store at {path}: nothing to archive.")
        return 0
    dest = path.parent / "_archive" / datetime.now().strftime("%Y%m%d_%H%M%S")
    dest.mkdir(parents=True, exist_ok=True)
    for f in files:
        f.rename(dest / f.name)
    print(f"Insight store moved to {dest}. Run `python -m dsc run` to build a new one from the current data.")
    return 0


def cmd_move_store(args) -> int:
    """Copy the insight store into a database named in connections.yaml (the file stays as it was)."""
    from .rdb import SqlDB, StoreError, copy_tables, settings_of
    from .store import DDL
    cfg = load(args.config)
    src_st = cfg.store_settings()
    try:
        dst_st = settings_of({"connection": args.to, "schema": args.schema}, cfg.root, "")
        print(f"Copying the insight store {src_st['label']} -> {dst_st['label']}")
        src, dst = SqlDB(src_st, read_only=True), SqlDB(dst_st)
        try:
            res = copy_tables(src, dst, DDL, replace=args.replace)
        finally:
            src.close()
            dst.close()
    except StoreError as e:
        print(f"ERROR: {e}")
        return 1
    bad = [t for t, (a, b) in res.items() if a != b]
    if bad:
        print(f"MISMATCH in {', '.join(bad)}: keep the current store setting.")
        return 1
    schema = f", schema: {args.schema}" if args.schema else ""
    print(f"Done. Now set in {cfg.config_dir / 'source.yaml'}:\n  store: {{connection: {args.to}{schema}}}\n"
          f"and, in the Viewer, nothing (it reads Central's setting). The old file stays as a backup.")
    return 0


def cmd_validate(args) -> int:
    cfg = load(args.config)
    errors, warns = validate(cfg)
    if errors and cfg.version is not None:            # an approved version that no longer validates
        from . import active_config
        from .run import last_good_instead
        alt = last_good_instead(cfg)
        if alt is not None and not validate(alt)[0]:
            active_config.rollback(cfg.config_dir, cfg.version, "validate: " + "; ".join(errors)[:250])
            print(f"Config version {cfg.version} has errors, so the last good version {alt.version} is active again "
                  "(ROLLED BACK):")
            for e in errors:
                print(f"  [ERROR v{cfg.version}] {e}")
            cfg, (errors, warns) = alt, validate(alt)
    print(f"Config: {cfg.config_dir}   (hash {cfg.hash}"
          + (f", approved version {cfg.version}" if cfg.version is not None else "") + ")")
    print(f"  {len(cfg.entity_types)} entity types, {len(cfg.dimensions)} dimensions, "
          f"{len(cfg.metrics)} metrics, {len(cfg.insights)} insights")
    if cfg.plugins:
        print(f"  plugin detectors: {', '.join(cfg.plugins)}")
    for w in warns:
        print(f"  [warn]  {w}")
    for e in errors:
        print(f"  [ERROR] {e}")
    print("VALID" if not errors else f"{len(errors)} ERROR(S)")
    return 0 if not errors else 1


def cmd_run(args) -> int:
    run(args.config, args.as_of, allow_after_data=getattr(args, "allow_after_data", False))   # DS-DATES
    return 0


def cmd_backfill(args) -> int:
    """Every date in a range, written into one copy of the store and swapped in at the end (one copy for the
    whole range, not one per date). A date that fails stops the backfill; the dates before it are kept."""
    allow = getattr(args, "allow_after_data", False)    # DS-DATES: refuse before any date is run
    if not allow:
        from .run import AfterDataError, after_data_message
        from .source import open_source
        last = open_source(load(args.config)).load().latest_date()
        if pd.Timestamp(args.date_to).date() > last:
            raise AfterDataError(after_data_message(args.date_to, last).replace("a run for", "a backfill up to"))
    store = Store(load(args.config).store_settings(), swap=True)
    try:
        for d in pd.date_range(args.date_from, args.date_to, freq="D"):
            run(args.config, d.date(), store=store, shadow=False,   # shadow rules count daily runs only
                allow_after_data=allow)
    finally:
        store.close()
    return 0


def cmd_show(args) -> int:
    cfg = load(args.config)
    store = _store(cfg)
    as_of = args.as_of or _latest(store)
    if not as_of:
        print("No insights stored yet. Run:  python -m dsc run")
        return 1
    sql = "SELECT * FROM dsc_insight WHERE as_of_date = {date}"
    params: list = [as_of]
    for col, val in (("entity_type", args.type), ("entity_id", args.entity), ("direction", args.direction),
                     ("insight_id", args.insight), ("period", args.period)):
        if val:
            sql += f" AND {col} = ?"
            params.append(val)
    df = store.query(sql + " ORDER BY score DESC", params)
    print(f"Insights as of {as_of}: {len(df)}"
          + (f"  (showing top {args.top})" if len(df) > args.top else ""))
    for r in df.head(args.top).itertuples():
        mark = "+" if r.direction == "good" else "-"
        new = "NEW " if r.is_new in (True, 1) else "    "
        print(f"\n {mark} {r.score:>3}  {new}[{r.period}] {r.title}  -  {r.entity_type}  ({r.insight_uid})")
        print(f"         {r.message}")
    return 0


def cmd_explain(args) -> int:
    cfg = load(args.config)
    store = _store(cfg)
    df = store.query("SELECT * FROM dsc_insight WHERE insight_uid = ?", [args.uid])
    if df.empty:
        print(f"No insight {args.uid}")
        return 1
    r = df.iloc[0]
    print(f"{r.title}  -  {r.entity_name} ({r.entity_type}, {r.label})   as of {pd.Timestamp(r.as_of_date).date()}")
    print(f"  {r.message}")
    print(f"  rule {r.insight_id} v{r.insight_version}, detector {r.detector}, period {r.period}")
    print(f"  score {r.score}  (severity {r.severity:.2f}, significance {r.significance:.2f}, "
          f"materiality {r.materiality:.2f})   new: {bool(r.is_new)}   first seen {pd.Timestamp(r.first_seen).date()}")
    print("  facts: " + json.dumps({k: v for k, v in json.loads(r.facts_json).items() if k != "drivers"}))
    d = store.query("SELECT * FROM dsc_insight_driver WHERE insight_uid = ? ORDER BY dimension, rank", [args.uid])
    if not d.empty:
        print("\n  Drivers:          member                         share of gap   share of base")
        for x in d.itertuples():
            w = f"{x.weight_pct:6.1f}%" if x.weight_pct == x.weight_pct and x.weight_pct is not None else "   n/a"
            print(f"    {x.dimension:<16} {x.member_name[:30]:<30} {x.contribution_pct:10.1f}%   {w:>12}")
    unit = cfg.metrics.get(r.metric, {}).get("unit", "number")
    ev = store.query(
        "SELECT dimension, member, value, num, den, prior_value FROM dsc_metric_snapshot "
        "WHERE as_of_date = {date} AND period = ? AND entity_type = ? AND entity_id = ? AND metric = ? "
        "ORDER BY dimension, value", [str(pd.Timestamp(r.as_of_date).date()), r.period, r.entity_type,
                                      r.entity_id, r.metric])
    if not ev.empty:
        names = store.query("SELECT entity_id, entity_name FROM dsc_entity WHERE as_of_date = {date} "
                            "AND entity_type = ?", [str(pd.Timestamp(r.as_of_date).date()), r.entity_type])
        names = dict(zip(names.entity_id, names.entity_name))
        parts = cfg.metrics.get(r.metric, {}).get("ratio")
        nu = cfg.metrics[parts[0]].get("unit", "number") if parts else unit
        du = cfg.metrics[parts[1]].get("unit", "number") if parts else unit
        print(f"\n  Evidence (dsc_metric_snapshot, {r.metric}):"
              + (f"   value = {parts[0]} / {parts[1]}" if parts else ""))
        for x in ev.itertuples():
            name = names.get(x.member, x.member) if x.dimension == "reportees" or x.member in names else x.member
            extra = (f"   {fmt(x.num, nu, cfg.currency()):>14} / {fmt(x.den, du, cfg.currency()):<14}"
                     if parts else f"   prior {fmt(x.prior_value, unit, cfg.currency()):>14}")
            print(f"    {x.dimension or 'total':<16} {(name or '(total)')[:30]:<30} "
                  f"{fmt(x.value, unit, cfg.currency()):>12}{extra}")
    return 0


def cmd_scorecard(args) -> int:
    cfg = load(args.config)
    store = _store(cfg)
    as_of = args.as_of or _latest(store)
    df = store.query(
        "SELECT metric, value, prior_value FROM dsc_metric_snapshot WHERE as_of_date = {date} AND period = ? "
        "AND entity_type = ? AND entity_id = ? AND dimension = ''", [as_of, args.period, args.type, args.entity])
    if df.empty:
        print("Nothing stored for that entity (use the entity_id shown by `show`).")
        return 1
    print(f"Scorecard  {args.type} {args.entity}   {args.period}   as of {as_of}")
    for x in df.itertuples():
        m = cfg.metrics.get(x.metric, {})
        u = m.get("unit", "number")
        print(f"  {m.get('label', x.metric):<34} {fmt(x.value, u, cfg.currency()):>16}"
              f"   prior {fmt(x.prior_value, u, cfg.currency()):>16}")
    return 0


def cmd_compare_engines(args) -> int:
    from .compare import compare
    n = compare(args.config, args.engine, quick=args.quick)
    print("SAME: the SQL engine gives the reference numbers." if n == 0 else
          f"{n} DIFFERENCE(S): keep `compute: {{engine: pandas}}` in source.yaml and send this output.")
    return 0 if n == 0 else 1


def cmd_config(args) -> int:
    """Approved versions of a config folder (DataSense_ConfigCore): adopt, submit, discard, restore, status, history."""
    from .config import DEFAULT_CONFIG_DIR
    from .config_kind import core, kind
    folder = Path(args.config) if args.config else DEFAULT_CONFIG_DIR
    try:
        dc, k = core(), kind()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        return 1
    a = args.action
    try:
        if a == "status":
            print("\n".join(dc.describe(dc.status(folder, k))))
            return 0
        if a == "history":
            rows = dc.history(folder)
            for r in rows:
                print(f"v{r['version']:04d}  {r['created']}  {r['event']:<8} by {r['author']}, approved by "
                      f"{r['approved_by']} ({r['approval_mode']})  {'' if r['verified'] else '[NOT OK] '}{r['reason']}")
            if not rows:
                print("Not adopted yet: python -m dsc --config <folder> config adopt --by <your name>")
            return 0
        if a == "adopt":
            out = dc.adopt(folder, k, by=args.by, reason=args.reason or "")
            print(f"Adopted {folder.resolve()}: the configuration in use is now approved version {out['version']}.")
            print("From now on runs read approved versions only; edits to these files take effect after "
                  "`config submit` (or a save in the console).")
        elif a == "submit":
            out = dc.submit(folder, k, by=args.by, reason=args.reason)
            print(f"Version {out['version']} is active ({', '.join(out['files'])} changed). It is used from the "
                  "next run; if that run fails, the last good version comes back by itself.")
        elif a == "discard":
            out = dc.discard(folder, k, by=args.by)
            print(f"Put back to the active version: {', '.join(out['discarded'])}. Your edits are kept in "
                  f"{out['kept_copy']}" if out["discarded"] else "Nothing to discard: the files match the active version.")
        elif a == "restore":
            out = dc.restore(folder, k, args.version, by=args.by, reason=args.reason)
            print(f"Version {out['version']} (a copy of version {args.version}) is active from the next run.")
        return 0
    except dc.CheckFailed as e:
        print("NOT ACCEPTED: nothing was changed.")
        for pr in e.problems:
            print(f"  [ERROR] {pr}")
        return 1
    except (dc.ConfigCoreError, TimeoutError) as e:
        print(f"NOT DONE: {e}")
        return 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m dsc", description="DataSense Central insight generator")
    p.add_argument("--config", default=None, help="config folder (default: ./config)")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("validate")
    sub.add_parser("archive-store", help="move the insight store aside (after switching data)")
    o = sub.add_parser("onboard", help="draft a config for a new dataset (a folder of tables)")
    o.add_argument("--data", required=True, help="folder of CSV / CSV.GZ / Parquet / Delta tables")
    o.add_argument("--out", required=True, help="workspace folder to write (config/, REVIEW.md, plugins/)")
    o.add_argument("--name", default=None, help="what to call the whole (e.g. 'All stores')")
    o.add_argument("--fy-start", type=int, default=4, help="first month of the financial year (default April)")
    o.add_argument("--preview", action="store_true", help="run the draft once and list what it finds")
    o.add_argument("--force", action="store_true")
    o.add_argument("--main", default=None, help="the main fact table, e.g. fact_login (default: the largest)")  # DS-FIX-MINMATCH
    o.add_argument("--min-match", type=float, default=None,                                                      # DS-FIX-MINMATCH
                   help="share of a column's codes that must be found in the other table to link them (default 0.98)")
    o.add_argument("--relationships", default=None,                                                               # DS-LINKS
                   help="relationships.yaml to use (default: <out>/relationships.yaml when it exists)")
    o.add_argument("--no-relationships", action="store_true", help="guess everything; ignore relationships.yaml")
    lk = sub.add_parser("links", help="how the tables link, and why a link is not made (nothing is written)")  # DS-LINKS
    lk.add_argument("--data", required=True, help="folder of tables (the gold folder)")
    lk.add_argument("--relationships", default=None, help="relationships.yaml to apply first")
    lk.add_argument("--min-match", type=float, default=None)
    lk.add_argument("--check", default=None, metavar="CHILD=MASTER",
                    help="measure one link, e.g. fact_login.EMP=dim_emp.EMP")
    r = sub.add_parser("run")
    r.add_argument("--as-of", default=None)
    r.add_argument("--allow-after-data", action="store_true",                                   # DS-DATES
                   help="run even when --as-of is after the last date in the data (insights will be misleading)")
    b = sub.add_parser("backfill")
    b.add_argument("--from", dest="date_from", required=True)
    b.add_argument("--to", dest="date_to", required=True)
    b.add_argument("--allow-after-data", action="store_true", help="as for run")              # DS-DATES
    s = sub.add_parser("show")
    s.add_argument("--as-of", default=None)
    s.add_argument("--type", default=None)
    s.add_argument("--entity", default=None)
    s.add_argument("--direction", choices=["good", "bad"], default=None)
    s.add_argument("--insight", default=None)
    s.add_argument("--period", default=None)
    s.add_argument("--top", type=int, default=20)
    e = sub.add_parser("explain")
    e.add_argument("uid")
    c = sub.add_parser("scorecard")
    c.add_argument("--type", required=True)
    c.add_argument("--entity", required=True)
    c.add_argument("--period", default="mtd")
    c.add_argument("--as-of", default=None)
    ms = sub.add_parser("move-store", help="copy the insight store into a database in connections.yaml")
    ms.add_argument("--to", required=True, help="a connection name in connections.yaml")
    ms.add_argument("--schema", default=None, help="the schema to keep it in (e.g. central_insurance)")
    ms.add_argument("--replace", action="store_true", help="overwrite tables that already have rows there")
    ce = sub.add_parser("compare-engines", help="check the SQL engine against the in-memory reference")
    ce.add_argument("--engine", choices=["duckdb", "sqlite", "connection"], default="duckdb",
                    help="connection: the database in source.yaml compute: {connection: ...}")
    ce.add_argument("--quick", action="store_true", help="the daily-run measures only")
    cf = sub.add_parser("config", help="approved versions of the config folder: adopt, submit, discard, restore, "
                                       "status, history")
    cf.add_argument("action", choices=["status", "history", "adopt", "submit", "discard", "restore"])
    cf.add_argument("--by", default=None, help="your name (recorded)")
    cf.add_argument("--reason", default=None, help="why (recorded; needed for submit and restore)")
    cf.add_argument("--version", type=int, default=None, help="restore: the version to copy")
    args = p.parse_args(argv)
    if args.cmd == "config":
        if args.action in ("adopt", "submit", "discard", "restore") and not args.by:
            p.error(f"config {args.action} needs --by <your name>")
        if args.action in ("submit", "restore") and not args.reason:
            p.error(f"config {args.action} needs --reason \"...\"")
        if args.action == "restore" and args.version is None:
            p.error("config restore needs --version <n>")
    try:
        return {"validate": cmd_validate, "config": cmd_config, "run": cmd_run, "backfill": cmd_backfill, "show": cmd_show,
                "explain": cmd_explain, "scorecard": cmd_scorecard,
                "archive-store": cmd_archive_store, "onboard": cmd_onboard, "links": cmd_links,
                "compare-engines": cmd_compare_engines, "move-store": cmd_move_store}[args.cmd](args)
    except ConfigError as ex:
        print(f"ERROR: {ex}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
