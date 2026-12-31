"""
Bronze -> silver -> gold for ANY dataset. Every dataset is built the same way; none is named in this code.

    data/<name>/bronze/   the files as delivered (CSV, CSV.GZ or Parquet), or read from a database; never edited
    data/<name>/silver/   typed Parquet, checked; bad rows in silver/_rejects/ with the reason
    data/<name>/gold/     Delta Lake tables without the private columns: what applications read
    config/<name>/schema.yaml   tables, types, keys, references, rules, private columns (engine.py explains them)
    config/<name>/plugins/pipeline.py   optional: what only this dataset needs (schema.yaml: plugins: plugins)

Run (from the project root) -- or VS Code: Terminal > Run Task > "Data: ..."
    python src/pipeline/workspace.py list
    python src/pipeline/workspace.py draft --name <name>            # write schema.yaml from bronze (review it)
    python src/pipeline/workspace.py build --name <name>            # bronze -> silver -> gold (drafts if missing)
    python src/pipeline/workspace.py build --name <name> --dry-run  # all checks in memory, write nothing
    python src/pipeline/workspace.py check-schema --name <name>     # schema.yaml against bronze, without building
    python src/pipeline/workspace.py check --name <name>            # the schema, then gold vs silver vs bronze
    python src/pipeline/workspace.py extract --name <name>          # only: database tables -> bronze (extract.py)
    python src/pipeline/workspace.py check-connections [--name <name>]   # connections.yaml: connect and test
    python src/pipeline/workspace.py publish --name <name>          # gold -> database again (publish.py)

Tables with `extract:` in schema.yaml are read from a database into bronze first, at the start of every build
(--no-extract builds from the bronze files already there). See extract.py and connections.py.

A build: [first] schema.yaml checked against bronze (check-schema): a problem stops it before anything is read or
written -> [1] the plugin's bronze check, if any -> [2] silver from schema.yaml (engine.py), staged only if the
reject rate is within max_reject_rate -> [3] the plugin's silver checks -> [4] gold: the plugin's gold model, or
silver as it is; private columns always left out; gold checks -> only then the new silver is swapped in and gold
written, so a failed build leaves yesterday's silver and gold as they were -> [5] the plugin's gold checks ->
[6] gold also written into a database, when schema.yaml has gold: publish (publish.py; for computing there).

Plugin hooks (all optional): adjust_schema(schema), before_silver(bronze), after_silver(bronze, silver_dir),
gold(silver) -> tables, gold_manifest() -> dict, after_gold(silver_dir, gold_dir). A hook stops the build by
raising SystemExit with the reason.

Needs: pandas, pyyaml; pyarrow (silver), deltalake (gold).
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import connections  # noqa: E402
import engine  # noqa: E402
import extract  # noqa: E402
import layout  # noqa: E402
import publish  # noqa: E402
from engine import TYPES, sha256  # noqa: E402,F401

PROJECT_ROOT = layout.PROJECT_ROOT
DATA = layout.DATA
CONFIG = layout.CONFIG

FLAGS = engine.FLAGS
KEYISH = r"(^|_)(id|code|key|no|ref|sku)$|^(id|sku)$"
PARENT = r"manager|parent|reports?_?to|supervisor|lead_id|boss|head_id"
PRIVATE_ANY = (r"phone|mobile|e_?mail|address|addr_|street|pin_?code|zip|postcode|dob|birth|aadhaar|aadhar|"
               r"(^|_)pan(_|$)|passport|ssn|national_id|bank_?acc|account_?no|ifsc|card_?no")
PLAN_TABLE = r"target|plan|budget|quota|goal"           # tables a delivery may come without (drafted optional)
PERSON_TABLE = r"customer|client|partner|patient|member|policyholder|person|people|contact|user|subscriber"


# --------------------------------------------------------------------------- paths
def paths(name: str, root: Path | None = None) -> dict:
    if name.startswith(("_", ".")) or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
        raise SystemExit(f"'{name}' is not a dataset name: use letters, digits, - and _ only")
    data = (root or DATA) / name
    return {"root": data, "bronze": data / "bronze", "silver": data / "silver", "gold": data / "gold",
            "schema": (CONFIG if root is None else root / "_config") / name / "schema.yaml"}


def bronze_files(bronze: Path) -> dict[str, Path]:
    out = {}
    for p in sorted(bronze.glob("*.csv")) + sorted(bronze.glob("*.csv.gz")) + sorted(bronze.glob("*.parquet")):
        stem = p.name[:-7] if p.name.endswith(".csv.gz") else p.stem
        out[re.sub(r"[^a-z0-9_]+", "_", stem.lower()).strip("_")] = p
    return out


def read_bronze(p: Path) -> pd.DataFrame:
    return engine.read_text(p)                                # as delivered (Parquet as text): only "" is empty


def move_legacy(ps: dict) -> list[str]:
    """CSV files put directly in data/<name>/ (not in bronze/): move them into bronze/."""
    loose = [p for p in ps["root"].glob("*") if p.is_file()
             and (p.suffix in (".csv", ".parquet") or p.name.endswith(".csv.gz"))]
    if not loose or ps["bronze"].exists():
        return []
    ps["bronze"].mkdir(parents=True)
    for p in loose:
        shutil.move(str(p), ps["bronze"] / p.name)
    return [p.name for p in loose]


# --------------------------------------------------------------------------- drafting schema.yaml
def _low(col) -> str:
    """A header as the drafting patterns read it: 'Patient ID' / 'patient-id' / 'PatientID' -> 'patient_id'."""
    c = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(col).strip())
    return re.sub(r"[^a-z0-9]+", "_", c.lower()).strip("_")


def guess_type(col: str, s: pd.Series) -> str:
    v = s[s.str.strip() != ""].str.strip()
    if v.empty:
        return "str"
    sample = v.head(20000)
    low = set(sample.str.lower().unique())
    if len(low) <= 2 and low <= set(FLAGS):
        return "flag"
    if sample.str.match(r"^\d{4}-\d{2}-\d{2}$").mean() > 0.99:
        return "date"
    if re.search(KEYISH, _low(col)) or re.search(PRIVATE_ANY, _low(col)):
        return "str"                       # codes and phone numbers stay text (leading zeros, letters)
    num = pd.to_numeric(sample, errors="coerce")
    if num.notna().mean() > 0.999:
        return "int" if (num.dropna() % 1 == 0).all() and not sample.str.contains(r"\.").any() else "float"
    return "str"


def draft(name: str, ps: dict | None = None) -> dict:
    ps = ps or paths(name)
    files = bronze_files(ps["bronze"])
    if not files:
        raise SystemExit(f"No CSV files in {ps['bronze']}")
    frames = {t: read_bronze(p) for t, p in files.items()}
    # DS-LINKS (2026-12-29): a column is a possible code when its name looks like one, names a manager, or is the
    # same name in two tables (a person code in a fact and in the people table). Codes are compared as the build reads them
    # (engine.clean_code: trimmed, written-out blanks empty, 12345.0 -> 12345).
    seen: dict = {}
    for t, df in frames.items():
        for c in df.columns:
            seen.setdefault(_low(c), set()).add(t)
    shared = {n for n, ts in seen.items() if len(ts) > 1}
    codes = {t: {c: engine.clean_code(df[c]).fillna("") for c in df.columns
                 if re.search(KEYISH, _low(c)) or re.search(PARENT, _low(c)) or _low(c) in shared}
             for t, df in frames.items()}
    tables = {}
    for t, df in frames.items():
        cols = {c: {"type": guess_type(c, df[c])} for c in df.columns}
        filled = {c: (df[c].str.strip() != "").all() for c in df.columns}
        key = next((c for c, v in codes[t].items() if (v != "").all() and v.is_unique and
                    not re.search(PARENT, _low(c)) and (re.search(KEYISH, _low(c)) or _low(c) in shared)), None)
        if key is None:                                       # a monthly table: (date, code) is the key
            dates = [c for c in df.columns if cols[c]["type"] == "date"]
            cands = [c for c in df.columns if re.search(KEYISH, _low(c))]
            key = next(([d, c] for d in dates for c in cands
                        if filled[d] and filled[c] and not df.duplicated([d, c]).any()), None)
        for c in ([key] if isinstance(key, str) else key or []):
            cols[c]["required"] = True
        for c in df.columns:
            if cols[c]["type"] == "date" and filled[c]:
                cols[c]["required"] = True
        tables[t] = {"source": files[t].name, "key": key, "columns": cols}
        if re.search(PLAN_TABLE, t) and any(v["type"] == "date" for v in cols.values()):
            tables[t]["optional"] = True        # a delivery without it still builds: review this choice
    # references: a code column whose values are (almost) all keys of another table, or of its own (a tree)
    keys = {t: v["key"] for t, v in tables.items() if isinstance(v["key"], str)}
    near = []                                                 # DS-LINKS: links not drafted, for the printout
    for t, df in frames.items():
        refs = {}
        for c, v in codes[t].items():
            if c == tables[t]["key"]:
                continue
            vals = set(v[v != ""])
            if not vals:
                continue
            hits = []
            for t2, k in keys.items():
                if t2 == t and not re.search(PARENT, _low(c)):
                    continue
                if t2 != t and not (re.search(KEYISH, _low(c)) or _low(c) == _low(k)):
                    continue                                  # a shared name links only to the same name
                kv = set(codes[t2][k])
                share = len(vals & kv) / len(vals)
                if share >= 0.99:
                    hits.append((c == k, t2 == t, share, t2, k))
                elif share >= 0.5 and (_low(c) == _low(k) or _low(c).endswith(_low(k))):
                    near.append(f"{t}.{c} -> {t2}.{k}: {share:.1%} of its codes found (needs 99%)")
            if hits:
                hits.sort(reverse=True)
                refs[c] = f"{hits[0][3]}.{hits[0][4]}"
        if refs:
            tables[t]["references"] = refs
    # DS-LINKS: both ends of a link are the same type (text) and read the same way, or no row would match
    for t, spec in tables.items():
        ends = [spec["key"]] if isinstance(spec["key"], str) else []
        ends += list((spec.get("references") or {}))
        for t2, s2 in tables.items():
            ends += [r.split(".", 1)[1] for c, r in (s2.get("references") or {}).items() if r.split(".")[0] == t]
        for c in dict.fromkeys(ends):
            if c in spec["columns"]:
                spec["columns"][c]["type"] = "str"
                spec["columns"][c]["clean"] = "code"
    private = {}
    for t, df in frames.items():
        cols = [c for c in df.columns if re.search(PRIVATE_ANY, _low(c))]
        if re.search(PERSON_TABLE, t):
            cols += [c for c in df.columns if re.search(r"name", _low(c)) and c not in cols]
        if cols:
            private[t] = cols
    out = {"dataset": name, "max_reject_rate": 0.01, "tables": tables, "private": private}
    if near:
        out["_near_links"] = near                             # printed by cmd_draft, not written
    return out


def write_schema(schema: dict, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    head = (f"# Schema of the '{schema['dataset']}' workspace, drafted from bronze on {date.today()}.\n"
            "# Review it: types (str, int, float, date, flag), keys, references (column: table.column) and\n"
            "# private columns (left out of gold). Rebuild with: python src/pipeline/workspace.py build "
            f"--name {schema['dataset']}\n\n")
    path.write_text(head + yaml.safe_dump(schema, sort_keys=False, width=110), encoding="utf-8")


def load_schema(path: Path) -> dict:
    """schema.yaml, checked and filled in by the engine (allowed_values_file merged)."""
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    try:
        return engine.normalise(raw, Path(path).parent)
    except SystemExit as e:
        raise SystemExit(f"{path}: {e}") from None


def load_plugin(schema: dict, schema_path: Path):
    """The dataset's own Python (schema.yaml `plugins: <folder>` with a pipeline.py), or None."""
    folder = schema.get("plugins")
    if not folder:
        return None
    d = (Path(schema_path).parent / folder).resolve()
    f = d / "pipeline.py"
    if not f.exists():
        raise SystemExit(f"{schema_path}: plugins: {folder} has no pipeline.py")
    import importlib.util
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))
    spec = importlib.util.spec_from_file_location(f"pipeline_plugin_{schema.get('dataset', d.parent.name)}", f)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _hook(plugin, name):
    return getattr(plugin, name, None) if plugin is not None else None


# --------------------------------------------------------------------------- bronze -> silver (in memory)
def build_silver(schema: dict, bronze: Path, ctx: dict | None = None, log=print):
    return engine.build_silver(schema, bronze, ctx, log=log)


money_totals = engine.money_totals
data_as_of = engine.data_as_of


# --------------------------------------------------------------------------- silver -> gold (in memory)
def build_gold(tables: dict, schema: dict, plugin=None) -> dict:
    """The plugin's gold model if the dataset has one, else silver as it is; private columns always left out."""
    hook = _hook(plugin, "gold")
    gold = dict(hook(tables)) if hook else {t: df for t, df in tables.items()}
    for t, cols in (schema.get("private") or {}).items():
        if t in gold:
            gold[t] = gold[t].drop(columns=[c for c in cols if c in gold[t].columns])
    return gold


def gold_checks(silver: dict, gold: dict, schema: dict, plugin=None) -> list[str]:
    problems = []
    for t in silver:
        if t in gold and _hook(plugin, "gold") is None and len(gold[t]) != len(silver[t]):
            problems.append(f"{t}: row count changed silver -> gold")
    for t, cols in (schema.get("private") or {}).items():
        left = set(gold.get(t, pd.DataFrame()).columns) & set(cols)
        if left:
            problems.append(f"{t}: private columns in gold: {sorted(left)}")
    return problems


def column_types(schema: dict) -> dict:
    return {t: {c: cs["type"] for c, cs in spec["columns"].items()} for t, spec in schema["tables"].items()}


# --------------------------------------------------------------------------- writing
def write_silver(tables, rejects, manifest, silver_dir: Path, as_of, types: dict | None = None,
                 commit: bool = True):
    """Everything to a temp folder first, then swapped in: silver is replaced completely or not at all.
    commit=False: leave it in the temp folder (returned as doc["_staged"]) for commit_silver() once gold has passed
    its checks, so a build that fails never leaves new silver beside yesterday's gold."""
    types = types or {}
    tmp = silver_dir.with_name(silver_dir.name + "_tmp")
    if tmp.exists():
        shutil.rmtree(tmp)
    (tmp / "_rejects").mkdir(parents=True)
    import pyarrow.parquet as pq
    from arrow_types import to_arrow
    for t, df in tables.items():                        # typed even when empty (an optional table)
        pq.write_table(to_arrow(df, types.get(t)), tmp / f"{t}.parquet")
    for t, df in rejects.items():
        if len(df):
            df.to_csv(tmp / "_rejects" / f"{t}_rejects.csv", index=False)
    doc = {"built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "data_as_of": as_of,
           "tables": manifest}
    (tmp / "_manifest.json").write_text(json.dumps(doc, indent=2, default=str), encoding="utf-8")
    if not commit:
        return {**doc, "_staged": tmp}
    commit_silver(tmp, silver_dir)
    return doc


def commit_silver(staged: Path, silver_dir: Path) -> None:
    """Swap a staged silver folder in (the old one goes only once the new one is in place)."""
    old = silver_dir.with_name(silver_dir.name + "_old")
    if old.exists():
        shutil.rmtree(old)
    if silver_dir.exists():
        silver_dir.rename(old)
    try:
        Path(staged).rename(silver_dir)
    except OSError:
        if old.exists() and not silver_dir.exists():
            old.rename(silver_dir)                          # put yesterday's back
        raise
    shutil.rmtree(old, ignore_errors=True)


def schema_problems(ps: dict) -> list[str]:
    """What is wrong with a dataset's schema.yaml that can be seen without building, reading only file headers:
    its structure (engine.normalise), its plugin, its extract settings (without connecting), and each bronze file:
    there (unless optional, or read from a database at build time) with every column the schema reads."""
    try:
        schema = load_schema(ps["schema"])
    except FileNotFoundError:
        return [f"{ps['schema']} does not exist yet: python src/pipeline/workspace.py draft --name <name>"]
    except (SystemExit, yaml.YAMLError) as e:
        return [str(e)]
    out = []
    try:
        load_plugin(schema, ps["schema"])
    except BaseException as e:                              # noqa: BLE001 - a plugin that doesn't load
        out.append(f"plugins: {e}")
    if extract.tables(schema):
        try:
            known = connections.load()
        except Exception as e:                              # noqa: BLE001
            out.append(f"connections.yaml: {e}")
            known = None
        out += [f"extract: {x}" for x in extract.spec_problems(schema, known)]
    for t, spec in schema["tables"].items():
        if spec.get("extract"):
            continue                                        # comes from the database at build time
        src = engine.bronze_path(ps["bronze"], spec["source"])
        if not src.exists():
            if not spec.get("optional"):
                out.append(f"{t}: {spec['source']} is not in {ps['bronze']} (or add 'optional: true')")
            continue
        try:
            cols = set(engine.header(src))
        except Exception as e:                              # noqa: BLE001
            out.append(f"{t}: {src.name} could not be read: {e}")
            continue
        missing = sorted(cs["from"] for cs in spec["columns"].values() if cs["from"] not in cols)
        if missing:
            out.append(f"{t}: {src.name} has no column(s) {', '.join(missing)}")
    return out


def read_silver(silver_dir: Path, names) -> dict:
    """Silver back from Parquet (gold is built from what silver holds), with plain calendar dates."""
    out = {}
    for t in names:
        df = pd.read_parquet(silver_dir / f"{t}.parquet")
        for c in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[c]):
                df[c] = df[c].dt.date
        out[t] = df
    return out


def write_gold(gold: dict, gold_dir: Path, schema: dict, silver_doc: dict, totals: dict, extra: dict | None = None):
    """Each table as a Delta table (typed), then the manifest LAST with every table's version, so a build that
    stopped halfway is found by `check`."""
    from arrow_types import to_arrow
    from deltalake import DeltaTable, write_deltalake
    gold_dir.mkdir(parents=True, exist_ok=True)
    for old in gold_dir.iterdir():                          # a table no longer built leaves gold
        if old.is_dir() and (old / "_delta_log").is_dir() and old.name not in gold:
            shutil.rmtree(old)
    types = column_types(schema)
    versions = {}
    for t, df in gold.items():
        write_deltalake(str(gold_dir / t), to_arrow(df, types.get(t)), mode="overwrite", schema_mode="overwrite")
        versions[t] = DeltaTable(str(gold_dir / t)).version()
        print(f"  {t:<24} {len(df):>9,} rows  -> Delta version {versions[t]}")
    doc = {"built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "data_as_of": silver_doc["data_as_of"], "silver_built_at_utc": silver_doc["built_at_utc"],
           "tables": {t: {"rows": int(len(df)), "delta_version": versions[t]} for t, df in gold.items()},
           "private_columns_left_out": schema.get("private") or {}, "money_totals": totals, **(extra or {})}
    (gold_dir / "_manifest.json").write_text(json.dumps(doc, indent=2, default=str), encoding="utf-8")
    return doc


# --------------------------------------------------------------------------- commands
def cmd_list(_args):
    names = layout.datasets()
    if not names:
        print("No datasets yet (data/ is empty).")
        return 0
    for n in names:
        ps = paths(n)
        layers = [k for k in ("bronze", "silver", "gold") if ps[k].exists()]
        print(f"  {n:<20} layers: {', '.join(layers) or '(none)'}   schema: "
              f"{'yes' if ps['schema'].exists() else 'not drafted'}")
    return 0


def cmd_draft(args, ps=None):
    ps = ps or paths(args.name)
    moved = move_legacy(ps)
    if moved:
        print(f"Moved {len(moved)} files into {ps['bronze']} (bronze holds the files as delivered).")
    if ps["schema"].exists() and not getattr(args, "force", False):
        print(f"{ps['schema']} exists: review it, or use --force to draft it again.")
        return 0
    s = draft(args.name, ps)
    near = s.pop("_near_links", [])                           # DS-LINKS
    write_schema(s, ps["schema"])
    print(f"Drafted {ps['schema']}:")
    for t, spec in s["tables"].items():
        refs = ", ".join(f"{c}->{v}" for c, v in (spec.get("references") or {}).items())
        print(f"  {t:<22} key {spec['key']}" + (f"   refs {refs}" if refs else ""))
    for t, cols in s["private"].items():
        print(f"  private (left out of gold): {t}: {', '.join(cols)}")
    if near:                                                  # DS-LINKS
        print("  Links NOT drafted (too few codes found; add the missing codes to the master, or add the reference "
              "by hand with orphans: keep):")
        for n in near:
            print(f"    {n}")
    return 0


def cmd_build(args, ps=None):
    import time
    t0 = time.perf_counter()
    ps = ps or paths(args.name)
    moved = move_legacy(ps)
    if moved:
        print(f"Moved {len(moved)} files into {ps['bronze']} (bronze holds the files as delivered).")
    if not ps["schema"].exists():
        print("No schema.yaml yet: drafting one from bronze (review it after this build).")
        cmd_draft(argparse.Namespace(name=args.name, force=False), ps)
    problems = schema_problems(ps)
    if problems:
        raise SystemExit("schema.yaml has problems, so nothing was built and yesterday's silver and gold stay:\n- "
                         + "\n- ".join(problems))
    schema = load_schema(ps["schema"])
    plugin = load_plugin(schema, ps["schema"])
    if _hook(plugin, "adjust_schema"):
        schema = plugin.adjust_schema(schema)
    if extract.tables(schema):
        if args.dry_run or getattr(args, "no_extract", False):
            print("[0] database tables: using the bronze files already there"
                  + (" (dry run)" if args.dry_run else ""))
        else:
            print("[0] database tables -> bronze")
            extract.run(schema, ps["bronze"])
    if _hook(plugin, "before_silver"):
        print("[1] bronze check")
        plugin.before_silver(ps["bronze"])
    print(f"[2] bronze -> silver ('{args.name}')")
    tables, rejects, manifest = build_silver(schema, ps["bronze"], {"config_dir": ps["schema"].parent})
    as_of = data_as_of(tables, schema)
    if args.dry_run:
        gold = build_gold(tables, schema, plugin)
        problems = gold_checks(tables, gold, schema, plugin)
        if problems:
            raise SystemExit("Gold checks FAILED:\n- " + "\n- ".join(problems))
        print(f"Dry run: data as of {as_of}; {len(gold)} gold tables; all checks passed. Nothing was written.")
        return 0
    sdoc = write_silver(tables, rejects, manifest, ps["silver"], as_of, column_types(schema), commit=False)
    staged = sdoc.pop("_staged")                          # new silver waits here until gold passes its checks
    names, totals = list(tables), money_totals(tables, schema)
    del tables, rejects                                    # gold is built from silver as written: one copy in memory
    try:
        if _hook(plugin, "after_silver"):
            print("[3] silver checks")
            plugin.after_silver(ps["bronze"], staged)
        print("[4] silver -> gold")
        silver = read_silver(staged, names)
        gold = build_gold(silver, schema, plugin)
        problems = gold_checks(silver, gold, schema, plugin)
        if problems:
            raise SystemExit("Gold checks FAILED, so neither silver nor gold was changed:\n- " + "\n- ".join(problems))
    except BaseException:
        shutil.rmtree(staged, ignore_errors=True)
        raise
    commit_silver(staged, ps["silver"])
    extra = dict(plugin.gold_manifest() if _hook(plugin, "gold_manifest") else {})
    from sysinfo import peak_memory_mb
    peak = peak_memory_mb()
    extra["build"] = {"seconds": round(time.perf_counter() - t0, 1), "peak_memory_mb": round(peak) if peak else None,
                      "silver_rows": {n: manifest[n]["rows_out"] for n in names}}
    write_gold(gold, ps["gold"], schema, sdoc, totals, extra)
    if _hook(plugin, "after_gold"):
        print("[5] gold checks")
        plugin.after_gold(ps["silver"], ps["gold"])
    if publish.settings(schema):
        print("[6] gold -> database (schema.yaml gold: publish)")
        publish.publish(gold, schema)
    print(f"Built '{args.name}': data as of {as_of}\nSilver: {ps['silver']}\nGold:   {ps['gold']}")
    print(f"({sum(extra['build']['silver_rows'].values()):,} rows in {time.perf_counter() - t0:.0f}s"
          + (f", peak memory {peak / 1024:.1f} GB)" if peak else ")"))
    return 0


def cmd_check_schema(args, ps=None):
    """schema.yaml against the bronze files, without building (headers only; fast)."""
    ps = ps or paths(args.name)
    problems = schema_problems(ps)
    for p in problems:
        print(f"FAIL  {p}")
    if not problems:
        print(f"OK    '{args.name}': schema.yaml reads, and every file and column it needs is in bronze.\n"
              f"      For the full check (types, rejects, gold checks) without writing anything: "
              f"python src/pipeline/workspace.py build --name {args.name} --dry-run")
    return 1 if problems else 0


def cmd_check(args, ps=None):
    ps = ps or paths(args.name)
    out, bad = [f"FAIL  schema: {p}" for p in schema_problems(ps)], False
    bad = bool(out)
    try:
        schema = load_schema(ps["schema"])
        sm = json.loads((ps["silver"] / "_manifest.json").read_text(encoding="utf-8"))
        gm = json.loads((ps["gold"] / "_manifest.json").read_text(encoding="utf-8"))
    except FileNotFoundError as e:
        print(f"FAIL  not built yet ({e.filename}). Run: python src/pipeline/workspace.py build --name {args.name}")
        return 1
    plugin = load_plugin(schema, ps["schema"])
    for t, m in sm["tables"].items():
        src = engine.bronze_path(ps["bronze"], m["source"])
        if not src.exists():
            if m["sha256"] != "absent":
                out.append(f"WARN  {t}: bronze file {m['source']} is gone")
        elif sha256(src) != m["sha256"]:
            out.append(f"WARN  {t}: bronze changed since the build: rebuild")
        if _hook(plugin, "gold"):
            continue                                      # the dataset's own gold model: its checks below
        g = gm["tables"].get(t)
        if g is None:
            out.append(f"FAIL  {t}: missing from gold"); bad = True
            continue
        if g["rows"] != m["silver_rows"]:
            out.append(f"FAIL  {t}: gold {g['rows']:,} rows, silver {m['silver_rows']:,}"); bad = True
    try:
        from deltalake import DeltaTable
        for t, g in gm["tables"].items():
            dt = DeltaTable(str(ps["gold"] / t))
            if dt.version() != g["delta_version"]:
                out.append(f"FAIL  {t}: Delta version {dt.version()}, manifest {g['delta_version']} "
                           f"(a build stopped halfway: rebuild)"); bad = True
            left = {f.name for f in dt.schema().fields} & set((schema.get("private") or {}).get(t, []))
            if left:
                out.append(f"FAIL  {t}: private columns in gold: {sorted(left)}"); bad = True
    except ImportError:
        out.append("WARN  deltalake not installed: Delta versions and gold columns not checked")
    if _hook(plugin, "after_gold"):
        try:
            plugin.after_gold(ps["silver"], ps["gold"])
        except SystemExit as e:
            out.append(f"FAIL  {e}"); bad = True
    print("\n".join(out) if out else f"OK    '{args.name}': bronze, silver and gold agree; no private columns.")
    return 1 if bad else 0


def cmd_extract(args, ps=None):
    ps = ps or paths(args.name)
    schema = load_schema(ps["schema"])
    if not extract.tables(schema):
        print(f"'{args.name}' reads no table from a database (no `extract:` in its schema.yaml).")
        return 0
    extract.run(schema, ps["bronze"], only=args.table or None)
    print(f"Bronze: {ps['bronze']}  (then: workspace.py build --name {args.name} --no-extract)")
    return 0


def cmd_publish(args, ps=None):
    """Write the gold already built into the database schema.yaml names (gold: publish), again."""
    ps = ps or paths(args.name)
    schema = load_schema(ps["schema"])
    if not publish.settings(schema):
        print(f"'{args.name}' has no gold: publish in its schema.yaml.")
        return 1
    gm = ps["gold"] / "_manifest.json"
    if not gm.exists():
        print(f"No gold yet: python src/pipeline/workspace.py build --name {args.name}")
        return 1
    from deltalake import DeltaTable
    names = json.loads(gm.read_text(encoding="utf-8"))["tables"]
    gold = {t: DeltaTable(str(ps["gold"] / t)).to_pandas() for t in names}
    publish.publish(gold, schema)
    return 0


def cmd_check_connections(args, ps=None):
    """Every connection in connections.yaml (or those a dataset uses): settings, driver, connect, test query."""
    path = connections.default_file()
    try:
        entries = connections.load()
    except connections.ConnectionError_ as e:
        print(f"FAIL  {e}")
        return 1
    if not entries:
        print(f"No connections: {path} does not exist or lists none (see connections.example.yaml).")
        return 1
    names = list(entries)
    if args.name:
        ps = ps or paths(args.name)
        schema = load_schema(ps["schema"])
        bad = extract.spec_problems(schema, entries)
        for b in bad:
            print(f"FAIL  {b}")
        names = sorted({schema["tables"][t]["extract"]["connection"] for t in extract.tables(schema)
                        if isinstance(schema["tables"][t].get("extract"), dict)} & set(entries))
        if not names and not bad:
            print(f"'{args.name}' reads no table from a database.")
            return 0
        if bad:
            return 1
    print(f"Connections: {path}")
    failed = 0
    for n in names:
        try:
            print(connections.check(entries[n]))
        except connections.ConnectionError_ as e:
            print(f"FAIL  {e}")
            failed += 1
    return 1 if failed else 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="Bronze -> silver -> gold for any dataset")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    for c in ("draft", "build", "check", "check-schema"):
        p = sub.add_parser(c)
        p.add_argument("--name", required=True)
        if c == "draft":
            p.add_argument("--force", action="store_true")
        if c == "build":
            p.add_argument("--dry-run", action="store_true")
            p.add_argument("--no-extract", action="store_true",
                           help="use the bronze files already there instead of reading the database tables again")
    e = sub.add_parser("extract", help="read the database tables of a dataset into bronze (nothing else)")
    e.add_argument("--name", required=True)
    e.add_argument("--table", nargs="+", help="only these tables")
    pb = sub.add_parser("publish", help="write the gold already built into the database (schema.yaml gold: publish)")
    pb.add_argument("--name", required=True)
    cc = sub.add_parser("check-connections", help="connect to each connection in connections.yaml and test it")
    cc.add_argument("--name", help="only the connections this dataset uses, and its extract settings")
    args = ap.parse_args(argv)
    return {"list": cmd_list, "draft": cmd_draft, "build": cmd_build, "check": cmd_check, "extract": cmd_extract,
            "check-connections": cmd_check_connections, "publish": cmd_publish,
            "check-schema": cmd_check_schema}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
