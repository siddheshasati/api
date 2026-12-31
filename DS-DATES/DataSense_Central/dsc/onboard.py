"""Setup assistant: draft a complete DataSense Central configuration from a folder of tables.

    python -m dsc onboard --data D:\\data\\retail --out workspaces\\retail [--name "Retail"] [--preview]

It reads every table in the folder (CSV, CSV.GZ, Parquet or Delta), profiles each column, and drafts the five
config files a person then reviews:

    source.yaml       tables, keys, the date of each fact, joins (by name and by matching values)
    entities.yaml     the company, place-like hierarchies (store < city < state < region), product groups,
                      and a people tree when a table points at itself (manager_id -> staff_id)
    dimensions.yaml   every low-cardinality column reachable from the main fact
    metrics.yaml      row counts, distinct counts, sums of amounts, rates from Y/N flags, target achievement,
                      averages (amount per order); units and good/bad direction guessed from names
    insights.yaml     a starter set of rules whose thresholds come from the data's own variability
    REVIEW.md         every guess, so a person can check it, and (with --preview) the insights it finds

Nothing here is specific to any business: it works from data shapes and column names only. The numbers in the
insights are still computed by the engine from the data; this only writes the configuration.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from . import io
from . import links as lk                                          # DS-LINKS: link reports, relationships.yaml

FLAG_VALUES = {"y", "n", "yes", "no", "true", "false", "0", "1", "t", "f"}
TRUE_VALUES = ["Y", "Yes", "YES", "y", "yes", "True", "true", "TRUE", "1", "T", "t"]
VOCAB_FILE = Path(__file__).with_name("onboard_vocab.yaml")     # column-name words; edit to taste
_V = yaml.safe_load(VOCAB_FILE.read_text(encoding="utf-8"))
MONEY, DAYS, LOWER_IS_BETTER, PLAN, PARENT, HEADLINE = ("|".join(_V[k]) for k in
                                                          ("money", "days", "lower_is_better", "plan", "parent",
                                                           "headline"))
ACRONYMS = set(_V["acronyms"])


def nice(name: str) -> str:
    """customer_age_band -> Customer age band; is_returned -> Returned."""
    n = re.sub(r"^(is|has|flag)[_\s]+", "", str(name).strip(), flags=re.I)
    n = re.sub(r"[_\s]+(id|code|no|num)$", "", n, flags=re.I) if not re.fullmatch(r"(id|code)", n, re.I) else n
    words = [w.upper() if w.lower() in ACRONYMS else w
             for w in re.split(r"[_\s]+", n) if w]
    s = " ".join(words)
    return s[:1].upper() + s[1:]


def bare(table: str) -> str:
    """dim_store -> store, fact_sales -> sales, tbl_customers -> customers."""
    return re.sub(r"^(dim|fact|fct|tbl|d|f|t|stg|gold|silver)_", "", table)


def slug(name: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", str(name).lower()).strip("_")


def low(name: str) -> str:
    """A header as the name patterns read it: 'Patient ID', 'patient-id', 'PatientID' -> 'patient_id'."""
    return re.sub(r"_+", "_", slug(re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(name).strip())))


# --------------------------------------------------------------------------- profiling
@dataclass
class Col:
    name: str
    kind: str                 # id | date | number | flag | category | text
    distinct: int
    nulls: float
    note: str = ""


@dataclass
class Table:
    name: str
    file: str
    df: pd.DataFrame
    cols: dict = field(default_factory=dict)
    key: str | None = None
    date: str | None = None
    monthly: bool = False
    role: str = "dim"         # dim | fact
    sampled: bool = False     # profiled from the first MAX_PROFILE_ROWS rows only
    future: float = 0.0       # DS-DATES: share of its date column after today (a fact only)


FUTURE_FACT = 0.05            # DS-DATES: a fact with more of its rows dated after today is pointed out in REVIEW.md


def future_share(t: "Table") -> float:
    """DS-DATES: the share of a table's dates that fall after today (due dates, renewals, plans)."""
    if not t.date:
        return 0.0
    d = pd.to_datetime(t.df[t.date], errors="coerce").dropna()
    return float((d > pd.Timestamp(date.today())).mean()) if len(d) else 0.0


def profile(df: pd.DataFrame) -> dict:
    out = {}
    n = len(df)
    for c in df.columns:
        s = df[c]
        nn = s.dropna()
        nn = nn[nn.astype(str).str.strip() != ""]
        d = int(nn.nunique())
        nulls = 1 - len(nn) / n if n else 1.0
        lc = low(c)
        sv = nn.astype(str).str.strip()
        sample = sv.head(5000)
        kind, note = "text", ""
        if d and set(sample.str.lower().unique()) <= FLAG_VALUES and d <= 2:
            kind = "flag"
        elif len(sample) and sample.str.match(r"^\d{4}-\d{2}-\d{2}([ T].*)?$|^\d{1,2}[/-]\d{1,2}[/-]\d{2,4}$").mean() > 0.95:
            kind = "date"
        elif len(sample) and pd.to_numeric(sample, errors="coerce").notna().mean() > 0.98:
            kind = "number"
            if re.search(r"(^|_)(id|code|no|ref|number)$|^id$", lc) or (d > 0.95 * len(nn) and d > 50 and
                                                                     not re.search(MONEY + "|" + DAYS, lc)):
                kind, note = "id", "numeric identifier"
        if kind == "text":
            if re.search(r"name|title|label", lc) and not re.search(r"(^|_)(id|code)$", lc) and d > 0.9 * len(nn):
                kind = "name"                          # each row's display name (a store's or product's name)
            elif re.search(r"(^|_)(id|code|ref|no|key)$|^id$", lc) or (len(nn) and d > 0.9 * len(nn) and d > 50):
                kind = "id"
            elif 2 <= d <= max(500, 0) and (d <= 0.5 * len(nn) or d <= 60):
                kind = "category"
        out[c] = Col(c, kind, d, round(nulls, 3), note)
    return out


MAX_PROFILE_ROWS = 1_000_000          # profiling reads at most this many rows of a table (the rest is not needed)


def load_tables(folder: Path, max_rows: int | None = MAX_PROFILE_ROWS) -> list[Table]:
    tables = []
    for p in sorted(folder.iterdir()):
        name = p.name
        if io.is_delta(p):
            stem = p.name
        elif name.endswith(".csv.gz"):
            stem = name[:-7]
        elif p.suffix.lower() in (".csv", ".parquet"):
            stem = p.stem
        else:
            continue
        df = io.read_table(p, limit=max_rows)
        df.columns = [str(c).strip() for c in df.columns]
        t = Table(slug(stem), name, df)
        if max_rows and len(df) >= max_rows:
            t.sampled = True
            print(f"  {name}: profiled from its first {max_rows:,} rows (the table is larger)")
        t.cols = profile(df)
        tables.append(t)
    if not tables:
        raise SystemExit(f"No tables (CSV, CSV.GZ, Parquet or Delta) found in {folder}")
    return tables


# --------------------------------------------------------------------------- structure
def find_keys(tables: list[Table]):
    for t in tables:
        for c, col in t.cols.items():
            s = t.df[c]
            if col.kind in ("id", "category", "text", "number") and s.notna().all() and s.is_unique and \
                    (col.kind == "id" or re.search(r"(^|_)(id|code|sku|key|no)$", low(c))):
                t.key = c
                break


def find_dates(tables: list[Table]):
    for t in tables:
        dates = [c for c, col in t.cols.items() if col.kind == "date"]
        if not dates:
            continue
        hint = [c for c in dates if re.search(r"date|day|_on$|_at$|month|period", low(c))]
        best = (hint or dates)[0]
        ser = pd.to_datetime(t.df[best], errors="coerce")
        t.date = best
        t.monthly = bool(len(ser.dropna()) and (ser.dropna().dt.day == 1).mean() > 0.99)


def find_joins(tables: list[Table], min_match: float = 0.98, hits: dict | None = None) -> tuple[dict, dict]:
    """child.column -> parent table (by name, else by matching values); and self-references (trees).

    DS-FIX-MINMATCH (2026-12-23): `min_match` is the share of a column's distinct codes that must be found in the
    other table's key for a link by NAME (default 0.98, as before). Real DWH data has old products and closed
    branches, so 0.95 may be needed. A link by matching values alone (names differ) still needs 100%.
    `hits`, if given, receives the match share of every link found (for REVIEW.md)."""
    by_key = {t.name: t for t in tables if t.key}
    key_sets = {n: set(lk.text(t.df[t.key])) for n, t in by_key.items()}   # DS-LINKS: built once, not per column
    joins, trees = {}, {}
    for t in tables:
        for c, col in t.cols.items():
            if col.kind not in ("id", "category", "number", "text") or c == t.key:
                continue
            sample = lk._codes(t.df[c], 2000)               # DS-LINKS: 10000.0 (a float column) reads 10000
            if not sample:
                continue
            # a table pointing at itself: a hierarchy of people or units
            if t.key and re.search(PARENT, low(c)):
                if sum(v in key_sets[t.name] for v in sample) / len(sample) > 0.95:
                    trees[t.name] = c
                    continue
            best = None
            for p in by_key.values():
                if p.name == t.name:
                    continue
                keys = key_sets[p.name]                     # DS-LINKS: the same reading on both sides
                hit = sum(v in keys for v in sample) / len(sample)
                named = low(c) == low(p.key) or low(c).endswith(low(p.key)) or low(p.key).endswith(low(c))
                if hit > min_match and (named or (col.kind == "id" and hit == 1.0 and len(sample) > 5)):  # DS-FIX-MINMATCH
                    score = (named, hit, -len(keys))
                    if best is None or score > best[0]:
                        best = (score, p.name)
            if best:
                joins[f"{t.name}.{c}"] = best[1]
                if hits is not None:                                # DS-FIX-MINMATCH
                    hits[f"{t.name}.{c}"] = best[0][1]
    return joins, trees


def classify(tables: list[Table], joins: dict, main: str | None = None) -> Table:
    """DS-FIX-MINMATCH (2026-12-23): `main` names the main fact table (e.g. fact_login). Without it the largest
    daily fact is taken, as before; that can pick a table whose dates run into the future (due dates)."""
    parents = set(joins.values())
    for t in tables:
        out = [j for j in joins if j.startswith(t.name + ".")]
        t.role = "fact" if t.date and (t.name not in parents or not t.key) and out else "dim"
    if main:                                                        # DS-FIX-MINMATCH
        m = next((t for t in tables if t.name == slug(main)), None)
        if m is None:
            raise SystemExit(f"--main {main}: no such table. Tables: {', '.join(t.name for t in tables)}")
        if not m.date:
            raise SystemExit(f"--main {main}: it has no date column, so it cannot be the main fact.")
        if not [j for j in joins if j.startswith(m.name + ".")]:
            raise SystemExit(f"--main {main}: none of its columns links to another table's key (try a lower "
                             f"--min-match, or check the codes against the master tables).")
        m.role = "fact"
        return m
    facts = [t for t in tables if t.role == "fact"]
    if not facts:
        raise SystemExit("No fact table found: a fact has a date column and points at other tables.")
    daily = [t for t in facts if not t.monthly] or facts
    return max(daily, key=lambda t: len(t.df))


def reachable(start: str, joins: dict) -> set:
    seen, todo = {start}, [start]
    while todo:
        cur = todo.pop()
        for child, parent in joins.items():
            if child.split(".")[0] == cur and parent not in seen:
                seen.add(parent)
                todo.append(parent)
    return seen


def nesting(df: pd.DataFrame, cols: list[str]) -> dict:
    """For each column, the closest coarser column it nests in (each value has exactly one parent value)."""
    parent = {}
    nun = {c: df[c].nunique() for c in cols}
    for a in cols:
        cands = []
        for b in cols:
            if a == b or nun[b] >= nun[a] or nun[b] < 2:
                continue
            if df[[a, b]].dropna().groupby(a)[b].nunique().max() == 1:
                cands.append(b)
        if cands:
            parent[a] = max(cands, key=lambda b: nun[b])
    return parent


def main_notes(tables: list[Table], main: Table) -> list[str]:
    """DS-DATES: which fact is the main one and why, and which facts are dated into the future (information only:
    the choice itself is unchanged, the fact with the most rows unless main: / --main names one)."""
    facts = [t for t in tables if t.role == "fact"]
    for t in facts:
        t.future = future_share(t)
    out = [f"main fact: `{main.name}` ({len(main.df):,} rows read): its date `{main.date}` decides \"today\" "
           "(the latest date on or before today). Change it with `main:` in relationships.yaml"]
    out += [f"`{t.name}` has {t.future:.0%} of its rows dated after today (`{t.date}`)"
            + (": it is the main fact. If it is not the table your business is counted on, set main: in "
               "relationships.yaml (or --main)" if t is main else "")
            for t in facts if t.future > FUTURE_FACT]
    return out


def structure(tables: list[Table], relationships: dict | None = None, main: str | None = None,
              min_match: float | None = None) -> dict:
    """DS-LINKS: keys, dates, links, reporting lines and the main fact: declared ones (relationships.yaml) as given,
    the rest guessed, and the report of every link not made. Used by onboard, `dsc links` and the console's Data
    model page, so all three agree. `problems` = declarations that can't be used; `main` is None when no main
    fact can be found (`main_problem` says why)."""
    find_keys(tables)
    find_dates(tables)
    rel = relationships or {}
    problems = lk.apply_declared(tables, rel)                       # declared dates and keys first
    d_joins, d_trees, more, link_notes, d_hits = lk.declared_joins(tables, rel)
    problems += more
    min_match = min_match if min_match is not None else float(rel.get("min_match", 0.98))
    join_match: dict = {}
    joins, trees = find_joins(tables, min_match, join_match) if rel.get("guess_others", True) else ({}, {})
    never = set(rel.get("not_links") or []) | set(d_joins)
    joins = {k: v for k, v in joins.items() if k not in never and k.split(".", 1)[1] not in
             {c for t, c in d_trees.items() if k.startswith(t + ".")}}
    trees = {t: c for t, c in trees.items() if f"{t}.{c}" not in never and t not in d_trees}
    joins.update(d_joins)
    trees.update(d_trees)
    join_match = {k: v for k, v in join_match.items() if k in joins}
    join_match.update(d_hits)
    main_t, main_problem = None, ""
    try:
        main_t = classify(tables, joins, main or rel.get("main"))
    except SystemExit as e:
        main_problem = str(e)
    declared = set(d_joins) | {f"{t}.{c}" for t, c in d_trees.items()}
    return {"joins": joins, "trees": trees, "join_match": join_match, "min_match": min_match, "main": main_t,
            "main_problem": main_problem, "declared": declared, "problems": problems, "link_notes": link_notes,
            "main_notes": main_notes(tables, main_t) if main_t else [],                       # DS-DATES
            "link_report": lk.report(tables, joins, trees, min_match, declared, join_match,
                                     excluded=set(rel.get("not_links") or []),
                                     guessing=rel.get("guess_others", True))}


# --------------------------------------------------------------------------- the draft
def draft(folder: Path, out_root: Path, name: str | None = None, fy_start: int = 4,
          main: str | None = None, min_match: float | None = None,     # DS-FIX-MINMATCH: main, min_match
          relationships: dict | None = None) -> dict:                 # DS-LINKS: what a person declared
    """`relationships` (relationships.yaml, dsc/links.py): the main fact, dates, keys, links and reporting line a
    person decided. They are used as given; only what they leave out is guessed (unless guess_others: false)."""
    tables = load_tables(folder)
    by = {t.name: t for t in tables}
    st = structure(tables, relationships, main, min_match)
    if st["problems"]:
        raise SystemExit("relationships.yaml can't be used:\n- " + "\n- ".join(st["problems"]))
    if st["main"] is None:
        raise SystemExit(st["main_problem"])
    joins, trees, join_match, min_match = st["joins"], st["trees"], st["join_match"], st["min_match"]
    main, declared, link_report, link_notes = st["main"], st["declared"], st["link_report"], st["link_notes"]
    notes: list[str] = []
    notes += main_notes(tables, main)                                # DS-DATES: why this main fact
    reach = reachable(main.name, joins)

    # ---------------- source.yaml
    try:
        rel = Path(os_relpath(folder, out_root))
    except ValueError:
        rel = folder.resolve()
    src_tables = {}
    for t in tables:
        spec = {"file": t.file}
        if t.role == "dim" and t.key:
            spec["key"] = t.key
        if t.role == "fact":
            spec["date"] = t.date
            if t.monthly:
                spec["date_grain"] = "month"
        src_tables[t.name] = spec
        notes.append(f"`{t.name}` ({len(t.df):,} rows): {t.role}" + (f", key `{t.key}`" if t.key else "")
                     + (f", date `{t.date}`" + (" (monthly)" if t.monthly else "") if t.role == "fact" else ""))
    source = {"data_dir": rel.as_posix(), "primary_fact": main.name, "tables": src_tables,
              "joins": dict(joins), "calendar": {"fiscal_year_start_month": fy_start},
              "compute": {"engine": "auto"},
              "store": {"engine": "duckdb", "path": "store/insight_store.duckdb"}}

    # ---------------- dimensions: categories reachable from the main fact
    dims, dim_of_col, group_of = {}, {}, {}
    big_dims = {t.name for t in tables if t.role == "dim" and len(t.df) > 5000}     # customers and the like
    for tname in [main.name] + sorted(reach - {main.name}):
        t = by[tname]
        if tname in trees:
            continue                                   # people are reached through the tree, not by role columns
        base = bare(tname)
        for c, col in t.cols.items():
            row_name = col.kind == "name" and tname not in big_dims and t.role == "dim"
            if not (col.kind == "category" or row_name) or c == t.key or f"{tname}.{c}" in joins:
                continue
            if row_name:
                dname, label = slug(base), nice(base)
            elif tname in big_dims and not low(c).startswith(base.lower().rstrip("s")):
                dname, label = slug(f"{base}_{c}"), f"{nice(base)} {nice(c).lower()}"
            else:
                dname, label = slug(c), nice(c)
            if dname in dims:
                dname, label = slug(f"{base}_{c}"), f"{nice(base)} {nice(c).lower()}"
            dims[dname] = {"column": f"{tname}.{c}", "label": label}
            dim_of_col[f"{tname}.{c}"] = dname
            group_of[dname] = 0 if tname == main.name else 2 if tname in big_dims else 1

    # the same column on another event table (Channel on logins and on renewals): one dimension for both
    other_facts = [t for t in tables if t.role == "fact" and t is not main]
    for dname, spec in dims.items():
        tname, c = spec["column"].split(".", 1)
        if tname != main.name:
            continue
        same = {f.name: f"{f.name}.{c2}" for f in other_facts for c2, col2 in f.cols.items()
                if low(c2) == low(c) and col2.kind == "category" and f"{f.name}.{c2}" not in joins}
        if same:
            spec["columns"] = {main.name: spec["column"], **same}
            notes.append(f"dimension `{dname}` is read from {', '.join(sorted(same))} too (the same column)")

    # ---------------- entities
    entities = {"company": {"kind": "all", "name": name or "All", "dimensions": []}}
    chains = {}
    for tname in sorted(reach - {main.name} - big_dims):
        t = by[tname]
        if tname in trees:
            continue
        cats = [c for c, col in t.cols.items() if col.kind in ("category", "name") and f"{tname}.{c}" in dim_of_col]
        if not cats:
            continue
        par = nesting(t.df, cats)
        in_chain = set(par) | set(par.values())
        for c in cats:
            if c in in_chain:
                chains[f"{tname}.{c}"] = f"{tname}.{par[c]}" if c in par else None
        if not in_chain:             # no hierarchy: the coarsest grouping becomes an entity (product category)
            c = min(cats, key=lambda x: t.cols[x].distinct)
            if t.cols[c].distinct <= 50:
                chains[f"{tname}.{c}"] = None
    ent_of_col = {}
    for col in sorted(chains, key=lambda c: by[c.split(".")[0]].cols[c.split(".")[1]].distinct):
        ename = dim_of_col[col]
        spec = {"kind": "attribute", "columns": [col]}
        if chains[col] and chains[col] in ent_of_col:
            spec["within"] = ent_of_col[chains[col]]
        entities[ename] = spec
        ent_of_col[col] = ename
    people = None
    for tname, parent_col in trees.items():
        if tname not in reach:
            continue
        t = by[tname]
        nm = next((c for c in t.cols if re.search(r"name", low(c)) and
                   t.cols[c].kind in ("name", "text", "category", "id")), t.key)
        lab = next((c for c in t.cols if t.cols[c].kind == "category" and c != parent_col and
                    re.search(r"role|designation|title|level|grade|band|type", low(c))), None)
        people = slug(bare(tname))
        while people in entities or people in dims:
            people += "_tree"
        spec = {"kind": "tree", "table": tname, "parent": parent_col, "name": nm, "scope": "team"}
        if lab:
            spec["label"] = lab
        entities[people] = spec
        dims["reportees"] = {"kind": "children", "of": people, "label": "Reportee"}
        notes.append(f"`{tname}` points at itself through `{parent_col}`: a reporting tree (`{people}`), "
                     f"each person's numbers include their whole team")

    # explaining dimensions for each entity: a level below it, then other groupings with few values
    def explain_dims(ename: str) -> list:
        spec = entities[ename]
        own = spec.get("columns", [None])[0]
        below = [dim_of_col[c] for c, p in chains.items() if p == own and c in dim_of_col]
        ancestors, cur = set(), own
        while cur and chains.get(cur):
            ancestors.add(dim_of_col[chains[cur]])
            cur = chains[cur]
        def rank(d):
            t_, c_ = dims[d]["column"].split(".")
            n_ = by[t_].cols[c_].distinct
            return (group_of.get(d, 1), n_ < 3, n_)
        others = sorted((d for d, v in dims.items() if "column" in v and d not in below and d not in ancestors
                         and v["column"] != own), key=rank)
        out = below + others
        if spec["kind"] == "tree":
            out = ["reportees"] + out
        return out[:6]
    for e in entities:
        entities[e]["dimensions"] = explain_dims(e)

    # ---------------- metrics
    metrics, notes_m, numeric_filters = {}, [], {}
    facts = [t for t in tables if t.role == "fact"]
    rows_of = {}
    for t in facts:
        label = nice(bare(t.name))
        m = slug(f"{bare(t.name)}_rows") if t is not main else "rows"
        if not t.monthly:
            metrics[m] = {"fact": t.name, "agg": "count", "unit": "count", "polarity": "higher",
                          "label": f"{label} (rows)"}
            rows_of[t.name] = m
        for c, col in t.cols.items():
            lc = low(c)
            if col.kind == "id" and c != t.key and f"{t.name}.{c}" not in joins and \
                    0.2 < col.distinct / max(len(t.df), 1) < 0.98:
                metrics[slug(nice(c)) + "s"] = {"fact": t.name, "agg": "count_distinct", "column": f"{t.name}.{c}",
                                                "unit": "count", "polarity": "higher", "label": nice(c) + "s"}
            if col.kind == "number" and f"{t.name}.{c}" not in joins:
                rest = re.sub(PLAN, "", lc).strip("_") if re.search(PLAN, lc) else lc   # target_admissions: a count
                unit = "inr" if (not rest or re.search(MONEY, rest)) else "days" if re.search(DAYS, rest) else "number"
                pol = "neutral" if re.search(PLAN, lc) else "lower" if re.search(LOWER_IS_BETTER, lc) else "higher"
                agg = "sum"
                metrics[slug(c)] = {"fact": t.name, "agg": agg, "column": f"{t.name}.{c}", "unit": unit,
                                    "polarity": pol, "label": nice(c)}
                numeric_filters[slug(c)] = {"column": f"{t.name}.{c}", "label": nice(c),   # "rows with X above 5"
                                            "unit": unit if unit in ("inr", "days") else "number"}
                if unit == "days":         # a duration is read as an average, not a total
                    metrics[slug(c)]["label"] = f"{nice(c)} (total)"
                    metrics[slug(c) + "_n"] = {"fact": t.name, "agg": "count_nonnull", "column": f"{t.name}.{c}",
                                               "unit": "count", "polarity": "neutral", "label": f"{nice(c)} (rows)"}
                    metrics["avg_" + slug(c)] = {"ratio": [slug(c), slug(c) + "_n"], "unit": "days",
                                                 "polarity": "lower", "comparable": True,
                                                 "label": f"Average {nice(c).lower()}"}
            if col.kind == "flag" and t.name in rows_of:
                vals = [v for v in TRUE_VALUES if v in set(t.df[c].dropna().astype(str))]
                if not vals:
                    continue
                base = slug(nice(c))
                pol = "lower" if re.search(LOWER_IS_BETTER, lc) else "higher"
                metrics[f"{base}_rows"] = {"fact": t.name, "agg": "count", "where": {f"{t.name}.{c}": vals[0]},
                                           "unit": "count", "polarity": pol, "label": f"{nice(c)} (rows)"}
                metrics[f"{base}_rate"] = {"ratio": [f"{base}_rows", rows_of[t.name]], "scale": 100, "unit": "pct",
                                           "polarity": pol, "comparable": True, "label": f"{nice(c)} rate"}
    money = [m for m, v in metrics.items() if v.get("fact") == main.name and v.get("unit") == "inr"
             and v.get("agg") == "sum" and v["polarity"] == "higher"]
    headline = next((m for m in money if re.search(HEADLINE, m)), money[0] if money else "rows")
    for m in money:
        if m != headline and re.search(r"gross|mrp|list", m):
            for d in [k for k, v in metrics.items() if v.get("fact") == main.name and v.get("unit") == "inr"
                      and v.get("polarity") == "lower"]:
                metrics[f"{d}_pct"] = {"ratio": [d, m], "scale": 100, "unit": "pct", "polarity": "lower",
                                       "comparable": True, "label": f"{metrics[d]['label']} %"}
    distinct = [m for m, v in metrics.items() if v.get("agg") == "count_distinct" and v.get("fact") == main.name]
    if headline in metrics and distinct:
        per = distinct[0][:-1] if distinct[0].endswith("s") else distinct[0]
        metrics[f"avg_{headline}_per_{per}"] = {
            "ratio": [headline, distinct[0]], "unit": metrics[headline]["unit"], "polarity": "higher",
            "comparable": True, "label": f"Average {metrics[headline]['label'].lower()} per "
                                         f"{metrics[distinct[0]]['label'].lower().rstrip('s')}"}
    achievement = None
    pairs = []          # each plan column against what it plans: an amount (target_revenue), a count (target_admissions)
    for m, v in list(metrics.items()):
        if v.get("polarity") == "neutral" and re.search(PLAN, m) and v.get("agg") == "sum":
            rest = re.sub(PLAN, "", m).strip("_")
            same = rest if rest in metrics and rest != m and metrics[rest].get("polarity") != "neutral" else None
            actual = same or (headline if v.get("unit") == "inr" else rows_of.get(main.name))
            if actual in metrics:
                pairs.append((v.get("unit") != "inr", m, actual))
    for _, m, actual in sorted(pairs):                                  # the amount's plan is "achievement"
        name = "achievement" if achievement is None and "achievement" not in metrics else f"{m}_achievement"
        achievement = achievement or name
        metrics[name] = {"ratio": [actual, m], "scale": 100, "unit": "pct", "polarity": "higher",
                         "comparable": True, "label": f"{metrics[actual]['label']} vs {metrics[m]['label'].lower()}"}
        notes_m.append(f"`{name}` = `{actual}` ÷ `{m}`: check this is the right pair")
    for m, v in metrics.items():
        if "ratio" in v or v["agg"] != "count":
            v.setdefault("volume", rows_of.get(v.get("fact", main.name), "rows"))
    for v in metrics.values():
        if "ratio" in v:
            v.setdefault("volume", "rows")

    # ---------------- insights, thresholds from the data's own swings
    lowest = [e for e, s in entities.items() if s["kind"] == "attribute" and
              not any(o.get("within") == e for o in entities.values())]
    places = [e for e, s in entities.items() if s["kind"] == "attribute"]
    swing = typical_swing(main, metrics, headline, entities, by)
    ins = []
    hl = metrics[headline]["label"]
    every = ["company"] + places + ([people] if people else [])
    ins.append({"id": f"{headline}_drop", "version": 1, "title": f"{hl} down vs the same days last month",
                "metric": headline, "detector": "change_vs_prior", "params": {"side": "drop", "min_change_pct": swing},
                "entities": every, "periods": ["mtd"], "explain_by": sorted({d for e in every
                                                                           for d in entities[e]["dimensions"]})[:6],
                "min_volume": 100,
                "message": f"{{entity}}'s {hl.lower()} is {{actual}}, {{change_pct}} vs {{expected}} for the same days "
                           f"last month. Led by: {{drivers}}."})
    ins.append(dict(ins[0], id=f"{headline}_rise", title=f"{hl} up vs the same days last month",
                    params={"side": "rise", "min_change_pct": swing}, entities=every[1:]))
    if achievement:
        tgt_fact = metrics[metrics[achievement]["ratio"][1]]["fact"]
        tr = reachable(tgt_fact, joins)
        ok = [e for e in every if entities[e]["kind"] == "all" or
              (entities[e]["kind"] == "attribute" and entities[e]["columns"][0].split(".")[0] in tr) or
              (entities[e]["kind"] == "tree" and entities[e]["table"] in tr)]
        floor = usual_low_achievement(by, metrics, achievement, main, joins)
        ins.append({"id": "behind_plan", "version": 1, "title": "Behind plan", "metric": achievement,
                    "detector": "below_threshold", "params": {"threshold": floor, "expected": 100}, "entities": ok,
                    "periods": ["mtd"], "explain_by": [d for d in ins[0]["explain_by"]
                                                         if any(d in entities[e]["dimensions"] for e in ok)],
                    "min_volume": 50, "max_per_entity_type": 8,
                    "message": "{entity} is at {actual} of plan ({num} of {den}). Main contributors: {drivers}."})
    for m, v in metrics.items():
        if v.get("comparable") and m != achievement:
            side = "high" if v["polarity"] == "lower" else "low"
            ents = lowest + ([people] if people else [])
            ins.append({"id": f"{m}_vs_peers", "version": 1,
                        "title": f"{v['label']} {'above' if side == 'high' else 'below'} peers",
                        "metric": m, "detector": "peer_outlier", "params": {"side": side, "z": 3, "min_peers": 8},
                        "entities": ents, "periods": ["mtd"],
                        "explain_by": [d for d in entities[ents[0]]["dimensions"] if d != "reportees"][:4],
                        "min_volume": 100,
                        "message": f"{{entity}}: {v['label'].lower()} is {{actual}}, against a median of {{expected}} "
                                   f"across {{peers_n}} peers. Main contributors: {{drivers}}."})
    # a bad-news rate (returns, readmissions, lapses) up on last month, for the company and each place
    for m, v in metrics.items():
        num = metrics.get((v.get("ratio") or [None])[0]) or {}
        if not (v.get("comparable") and v.get("polarity") == "lower" and num.get("where") and
                num.get("fact") == main.name and v["ratio"][1] == rows_of.get(main.name)):
            continue
        ents = ["company"] + places
        cut = rate_swing(main, num["where"], [entities[e]["columns"][0] for e in places], by, joins)
        ins.append({"id": f"{m}_rise", "version": 1, "title": f"{v['label']} up vs the same days last month",
                    "metric": m, "detector": "change_vs_prior", "params": {"side": "rise", "min_change_pct": cut},
                    "entities": ents, "periods": ["mtd"],
                    "explain_by": sorted({d for e in ents for d in entities[e]["dimensions"]})[:6],
                    "min_volume": 100,
                    "message": f"{{entity}}'s {v['label'].lower()} is {{actual}}, {{change_pct}} vs {{expected}} for "
                               f"the same days last month. Led by: {{drivers}}."})
    files = {"source.yaml": source, "entities.yaml": {"entity_types": entities},
             "dimensions.yaml": {"dimensions": dims, **({"numeric_filters": numeric_filters} if numeric_filters else {})},
             "metrics.yaml": {"periods": {"mtd": {}, "lm": {}, "qtd": {},
                                                                                     "ytd": {}}, "metrics": metrics},
             "insights.yaml": {"insights": ins}}
    review = {"tables": notes, "metrics": notes_m, "headline": headline, "swing": swing, "joins": joins,
              "trees": trees, "main": main.name, "sampled": [x.file for x in tables if x.sampled],
              "join_match": join_match,                             # DS-FIX-MINMATCH
              "link_report": link_report, "link_notes": link_notes, "declared": sorted(declared),   # DS-LINKS
              "min_match": min_match}
    return {"files": files, "review": review}


def os_relpath(to: Path, start: Path) -> str:
    import os
    return os.path.relpath(Path(to).resolve(), Path(start).resolve())


def typical_swing(main: Table, metrics: dict, headline: str, entities: dict, by: dict) -> int:
    """How much the headline usually moves month to month at the finest place level: the 90th percentile of
    absolute month-on-month changes, rounded to 5 and kept between 15% and 60%. Rules below that would fire
    on ordinary noise."""
    try:
        col = metrics[headline]["column"].split(".")[1] if "column" in metrics[headline] else None
        d = main.df.copy()
        d["_m"] = pd.to_datetime(d[main.date], errors="coerce").dt.to_period("M")
        d["_v"] = pd.to_numeric(d[col], errors="coerce") if col else 1.0
        key = next((c for c, col_ in main.cols.items() if c != main.key and col_.kind in ("id", "category")
                    and 10 <= col_.distinct <= 5000), None)
        g = d.groupby([key, "_m"])["_v"].sum().unstack() if key else d.groupby("_m")["_v"].sum().to_frame().T
        g = g.iloc[:, -7:-1]                         # the six full months before the last
        ch = (g.pct_change(axis=1) * 100).abs().stack()
        p90 = float(np.nanpercentile(ch, 90)) if len(ch) else 30.0
    except Exception:                                  # noqa: BLE001
        p90 = 30.0
    return int(min(60, max(15, round(p90 / 5) * 5)))


def rate_swing(main: Table, where: dict, place_cols: list, by: dict, joins: dict) -> int:
    """How much a Y/N rate usually moves month to month for the company and each place: the 90th percentile of
    absolute month-on-month changes over the six full months before the last, rounded to 5, kept in 15%..60%."""
    try:
        d = main.df.copy()
        d["_m"] = pd.to_datetime(d[main.date], errors="coerce").dt.to_period("M")
        (col, val), = [(k.split(".", 1)[1], str(x)) for k, x in where.items()]
        d["_hit"] = d[col].astype(str).eq(val)
        changes = []
        groups = [None]
        for pc in place_cols:                          # a place reached in one step from the main fact
            pt, pcol = pc.split(".", 1)
            link = next((k.split(".", 1)[1] for k, t in joins.items() if k.startswith(main.name + ".") and t == pt),
                        None)
            if link and by[pt].key:
                look = by[pt].df.set_index(by[pt].key)[pcol]
                look = look[~look.index.duplicated()]
                d[f"_g{len(groups)}"] = d[link].map(look)
                groups.append(f"_g{len(groups)}")
        for g in groups:
            keys = ["_m"] if g is None else [g, "_m"]
            r = d.groupby(keys)["_hit"].mean()
            r = r.to_frame().T if g is None else r.unstack()
            r = r.iloc[:, -7:-1]
            changes.append((r.pct_change(axis=1) * 100).abs().stack())
        ch = pd.concat(changes).replace([np.inf, -np.inf], np.nan).dropna()
        p90 = float(np.nanpercentile(ch, 90)) if len(ch) else 30.0
    except Exception:                                  # noqa: BLE001
        p90 = 30.0
    return int(min(60, max(15, round(p90 / 5) * 5)))


def usual_low_achievement(by: dict, metrics: dict, achievement: str, main: Table, joins: dict) -> int:
    """The achievement level only the weakest 10% of units fall below in a normal month, from the months before
    the last; kept between 60% and 90%. Below that, 'behind target' is news rather than routine."""
    try:
        num, den = metrics[achievement]["ratio"]
        tf = by[metrics[den]["fact"]]
        link = next(c.split(".")[1] for c, p in joins.items() if c.startswith(tf.name + "."))
        mlink = next(c.split(".")[1] for c, p in joins.items()
                     if c.startswith(main.name + ".") and p == joins[f"{tf.name}.{link}"])
        a = main.df.assign(_m=pd.to_datetime(main.df[main.date]).dt.to_period("M"),
                           _v=pd.to_numeric(main.df[metrics[num]["column"].split(".")[1]], errors="coerce"))
        a = a.groupby([mlink, "_m"])._v.sum()
        t = tf.df.assign(_m=pd.to_datetime(tf.df[tf.date]).dt.to_period("M"),
                         _v=pd.to_numeric(tf.df[metrics[den]["column"].split(".")[1]], errors="coerce"))
        t = t.groupby([link, "_m"])._v.sum()
        r = (a / t).dropna() * 100
        months = sorted(r.index.get_level_values(1).unique())[-7:-1]
        r = r[r.index.get_level_values(1).isin(months)]
        p10 = float(np.nanpercentile(r, 10)) if len(r) else 85.0
    except Exception:                                  # noqa: BLE001
        p10 = 85.0
    return int(min(90, max(60, (p10 // 5) * 5)))


def write(result: dict, out_root: Path, preview: dict | None = None):
    cfg = out_root / "config"
    cfg.mkdir(parents=True, exist_ok=True)
    head = "# Drafted by `python -m dsc onboard` on {d}. Review every line: this is a starting point.\n"
    for fname, obj in result["files"].items():
        (cfg / fname).write_text(head.format(d=date.today()) + yaml.safe_dump(obj, sort_keys=False, allow_unicode=True,
                                                                               width=110), encoding="utf-8")
    r = result["review"]
    lines = ["# Setup review", "", f"Drafted on {date.today()} from the data. Check each point, edit the YAML in "
             "`config/`, then `python -m dsc --config config validate` and `run`.", "", "## Tables", ""]
    lines += [f"- {n}" for n in r["tables"]]
    if r.get("sampled"):
        lines += ["", f"Profiled from their first {MAX_PROFILE_ROWS:,} rows (larger tables): "
                  f"{', '.join(r['sampled'])}. Thresholds come from those rows; check them in the Rule lab."]
    jm = r.get("join_match") or {}                                  # DS-FIX-MINMATCH: show each link's match
    dec = set(r.get("declared") or [])
    lines += ["", "## Joins", ""] + [f"- `{k}` → `{v}`" + (f" ({jm[k]:.1%} of its codes found"
                                     + ("; the rest count under a blank" if jm[k] < 1 else "") + ")" if k in jm else "")
                                     + (" — declared in relationships.yaml" if k in dec else "")
                                     for k, v in r["joins"].items()]
    lines += [f"- `{t}.{c}` → `{t}` (reporting line)" + (" — declared" if f"{t}.{c}" in dec else "")
              for t, c in (r.get("trees") or {}).items()]
    lines += [f"- Note: {n}" for n in r.get("link_notes") or []]
    rep = r.get("link_report")                                      # DS-LINKS: why the other links were not made
    if rep:
        lines += ["", "## Links not made, and why", "",
                  "To make one: add it under `links:` in `relationships.yaml` (once its problem is fixed) and draft "
                  "again. The console's Data model page shows the same, and checks a link before you save it.", ""]
        lines += [f"- `{x['from']}` → `{x['to']}` ({x['found']:.1%} of codes found): " + "; ".join(x["reasons"])
                  for x in rep["refused"]] or ["- none"]
        nokey = [k for k in rep["keys"] if not k["key"] and not k.get("fact")]
        lines += ["", "## Tables with no key", "", "Nothing can link to these tables.", ""]
        for k in nokey:
            lines += [f"- `{k['table']}.{n['column']}`: " + ("; ".join(n["problems"]) or "unique and filled")
                      for n in k.get("near") or []] or [f"- `{k['table']}`: " + "; ".join(k["problems"])]
        if not nokey:
            lines += ["- none"]
    lines += ["", "## Metrics", "", f"- Headline metric: `{r['headline']}` (change rules use it)",
              f"- Change rules fire at ±{r['swing']}%: the usual month-on-month swing (90th percentile) in this data"]
    lines += [f"- {n}" for n in r["metrics"]]
    lines += ["", "## Check before going live", "",
              "- Units: `inr` amounts, `pct` rates, `days` durations, `count`, `number` (guessed from column names).",
              "- Direction (`polarity`): `lower` is better for costs, discounts, returns, delays …; guessed from names.",
              "- Thresholds in `insights.yaml` (plan floor from your data, peers z = 3, minimum volumes) suit most data; tune them in "
              "the console's Rule lab.", "- Add your own insight types: see `plugins/README.md`."]
    if preview:
        lines += ["", "## Preview", "", f"As of {preview['as_of']}: **{preview['insights']} insights**.", "",
                  "| Rule | Fired |", "|---|---|"] + [f"| {k} | {v} |" for k, v in preview["by_rule"].items()]
        lines += ["", "Top insights:", ""] + [f"- {m}" for m in preview["top"]]
    (out_root / "REVIEW.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out_root / "plugins").mkdir(exist_ok=True)
    ex = Path(__file__).resolve().parents[1] / "plugin_examples" / "README.md"
    if ex.exists() and not (out_root / "plugins" / "README.md").exists():
        (out_root / "plugins" / "README.md").write_text(ex.read_text(encoding="utf-8"), encoding="utf-8")


def run_preview(out_root: Path, as_of: date | None = None) -> dict:
    """Run the drafted config once on a temporary SQLite store and summarise what fires."""
    import shutil
    import tempfile
    from .config import load
    from .run import run
    from .store import Store
    tmp = Path(tempfile.mkdtemp())
    cfg = tmp / "config"
    shutil.copytree(out_root / "config", cfg)
    src = yaml.safe_load((cfg / "source.yaml").read_text(encoding="utf-8"))
    d = Path(src["data_dir"])
    src["data_dir"] = str(d if d.is_absolute() else (out_root / d).resolve())
    src["store"] = {"engine": "sqlite", "path": str(tmp / "preview.sqlite")}
    if (out_root / "plugins").is_dir():
        src["plugins_dir"] = str((out_root / "plugins").resolve())
    (cfg / "source.yaml").write_text(yaml.safe_dump(src, sort_keys=False), encoding="utf-8")
    load(cfg)
    res = run(cfg, as_of, log=lambda *_: None)
    st = Store("sqlite", str(tmp / "preview.sqlite"))
    ins = st.query("SELECT insight_id, message, score FROM dsc_insight ORDER BY score DESC")
    st.close()
    return {"as_of": str(res["as_of"]), "insights": int(res["insights"]),
            "by_rule": ins.groupby("insight_id").size().to_dict(), "top": ins.message.head(10).tolist()}
