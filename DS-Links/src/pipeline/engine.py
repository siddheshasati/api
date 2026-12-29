"""
Bronze -> silver for any dataset, driven only by its schema.yaml (config/<dataset>/schema.yaml). No dataset is
named in this file: every table, column, rule and message comes from the schema.

A table in schema.yaml:

    fact_orders:
      source: Orders.csv                # the bronze file: .csv, .csv.gz or .parquet (the same name with another
                                        # of those endings is found too)
      key: [order_id]                   # one column or several; must be unique and filled
      optional: false                   # true: a missing / empty file becomes an empty table (with a note)
      optional_hint: "..."              # what to say when a required file is missing or empty
      keep_extra_columns: true          # bronze columns not in `columns` are kept as text (false: ignored)
      duplicates: keep_first            # keep_first (later duplicates rejected) | reject_all
      columns:                          # silver name: spec, in order
        order_id:   {from: Order No, type: int, required: true}
        order_date: {from: Order Date, type: date, required: true}
        store_code: {from: Store, type: str, clean: code}   # clean: code = tidy a code before it is read (below)
      allowed:                          # values a column may have
        channel: {values: [Store, Online], on_unknown: warn}   # warn: keep the row, report | reject
      derived:                          # new columns, in order
        - {column: status_group, map_from: status, groups_file: reference/status_groups.yaml,
           unmapped: "status: not in status_groups.yaml"}
        - {column: is_closed, equals: [status_group, closed]}
        - {column: is_decided, in: [status_group, [closed, cancelled]]}
        - {column: order_month, month_of: order_date}
        - {column: order_fy, fiscal_year_of: order_date}        # April-March, as "FY2026-27"
      checks:                           # a row breaking one is rejected (only when both values are there)
        - {rule: "ship_date >= order_date", message: ship_date before order_date}
        - {rule: "plan_month is month_start"}
      clear_self_reference: manager_id  # someone who is their own manager is the top of a chain
      references:                       # column: table.column, or {to: table.column, orphans: keep | reject}
                                        # keep: a code not found stays (counted as a warning; apps show it blank)
      extract:                          # optional: read the bronze file from a database (extract.py)
        connection: dwh                 # a name in connections.yaml
        query: SELECT ... FROM ...      # one SELECT; columns matched to `from` names ignoring case, spaces, _
        product_id: dim_product.product_id

Top level: dataset, max_reject_rate, as_of (table.column for "data as of"), allowed_values_file, private
(columns left out of gold), plugins (the dataset's own Python, see workspace.py).

Types: str, int, float, date (YYYY-MM-DD), flag (Y/N text: Y, N, yes, no, true, false), yn (Y/N -> true/false),
bool01 (1/0 -> true/false).

clean: code (DS-LINKS, 2026-12-29) tidies a code column before it is typed, so the same code is written the same way
in every table: spaces around it go, "nan" / "None" / "NULL" / "NA" / "#N/A" / "-" become empty, and a whole number
written as a decimal (12345.0, as a notebook writes a number column with blanks) loses its ".0". Leading zeros and
letters are kept. workspace.py draft sets it on every key and reference column.
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

TYPES = ("str", "int", "float", "date", "flag", "yn", "bool01")
FLAGS = {"y": "Y", "n": "N", "yes": "Y", "no": "N", "true": "Y", "false": "N", "t": "Y", "f": "N"}
OPS = {">=": "ge", "<=": "le", ">": "gt", "<": "lt", "==": "eq", "!=": "ne"}
CLEANS = (None, "code")                                     # DS-LINKS: column `clean:` values
WRITTEN_BLANKS = {"nan", "none", "null", "na", "n/a", "#n/a", "-", "<na>", "nat"}


def sha256(path: Path) -> str:
    if not path.exists():
        return "absent"
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def clean_code(raw: pd.Series) -> pd.Series:
    """DS-LINKS: a code as one spelling: trimmed, written-out blanks empty, a trailing '.0' on a whole number gone
    ('12345.0' -> '12345'; '012' and 'E1234' unchanged)."""
    s = raw.astype("string").str.strip()
    s = s.mask(s.str.lower().isin(WRITTEN_BLANKS), "")
    return s.str.replace(r"^(-?\d+)\.0+$", r"\1", regex=True).astype(object).where(s.notna(), None)


def prepared(raw: pd.Series, cs: dict) -> pd.Series:
    """DS-LINKS: the bronze text of a column as its spec reads it (clean: code applied)."""
    return clean_code(raw) if cs.get("clean") == "code" else raw


def cast_column(raw: pd.Series, typ: str):
    """Returns (typed series, mask of values that were present but could not be read)."""
    s = raw.astype(str).str.strip() if raw.dtype != object else raw.str.strip()
    present = s.notna() & (s != "")
    s = s.where(present)
    if typ == "str":
        return s, pd.Series(False, index=s.index)
    if typ == "int":
        num = pd.to_numeric(s, errors="coerce")
        bad = present & (num.isna() | (num % 1 != 0))
        return num.where(~bad).astype("Int64"), bad
    if typ == "float":
        num = pd.to_numeric(s, errors="coerce").astype(float)     # float even when every value is whole
        return num.round(2), present & num.isna()
    if typ == "date":
        dt = pd.to_datetime(s, errors="coerce", format="%Y-%m-%d")
        return dt, present & dt.isna()
    if typ == "yn":
        m = s.str.upper().map({"Y": True, "N": False})
        return m.astype("boolean"), present & m.isna()
    if typ == "bool01":
        m = s.map({"1": True, "0": False})
        return m.astype("boolean"), present & m.isna()
    if typ == "flag":
        m = s.str.lower().map(FLAGS)
        return m.where(present), present & m.isna()
    raise ValueError(f"unknown type {typ}")


def fiscal_year(d: pd.Series, start_month: int = 4) -> pd.Series:
    """Financial year label: with an April start, 2026-09-27 -> 'FY2026-27'."""
    year = d.dt.year.astype("Int64")
    start = year.where(d.dt.month >= start_month, year - 1)
    label = "FY" + start.astype(str) + "-" + (start + 1).astype(str).str[-2:]
    return label.where(start.notna())


# --------------------------------------------------------------------------- the schema
def normalise(schema: dict, config_dir: Path | None = None) -> dict:
    """Fill defaults, merge allowed_values_file, check what can be checked. Returns a new dict."""
    import copy
    if schema.get("_normalised"):
        return schema
    s = copy.deepcopy(schema)
    problems = []
    for t, spec in (s.get("tables") or {}).items():
        spec.setdefault("columns", {})
        for c, cs in spec["columns"].items():
            cs.setdefault("from", c)
            if cs.get("type") not in TYPES:
                problems.append(f"{t}.{c}: type must be one of {TYPES}")
            if cs.get("clean") not in CLEANS:                                     # DS-LINKS
                problems.append(f"{t}.{c}: clean must be code (or left out)")
        k = spec.get("key")
        spec["key"] = [k] if isinstance(k, str) else list(k or [])
        for c in spec["key"]:
            if c in spec["columns"]:
                spec["columns"][c]["required"] = True
        if not isinstance(spec.get("optional", False), bool):
            problems.append(f"{t}: optional must be true or false")
        if spec.get("duplicates", "keep_first") not in ("keep_first", "reject_all"):
            problems.append(f"{t}: duplicates must be keep_first or reject_all")
        refs = {}
        for c, target in (spec.get("references") or {}).items():
            r = {"to": target} if isinstance(target, str) else dict(target)
            r.setdefault("orphans", "reject")
            if r["orphans"] not in ("keep", "reject"):                            # DS-LINKS
                problems.append(f"{t}.{c}: orphans must be keep or reject")
            t2 = r["to"].split(".")[0]
            if t2 not in s["tables"]:
                problems.append(f"{t}.{c}: references unknown table {t2}")
            refs[c] = r
        spec["references"] = refs
        for a in spec.get("allowed") or {}:
            if a not in spec["columns"]:
                problems.append(f"{t}.allowed: unknown column {a}")
        ex = spec.get("extract")                          # read from a database (extract.py): checked there too
        if ex is not None and (not isinstance(ex, dict) or not ex.get("connection") or not ex.get("query")):
            problems.append(f"{t}: extract needs connection (a name in connections.yaml) and query")
    f = s.get("allowed_values_file")
    if f and config_dir is not None and (Path(config_dir) / f).exists():
        merge_allowed(s, yaml.safe_load((Path(config_dir) / f).read_text(encoding="utf-8")) or {}, f, problems)
    for t, cols in (s.get("private") or {}).items():
        if t not in s.get("tables", {}):
            problems.append(f"private: unknown table {t}")
    if problems:
        raise SystemExit("schema.yaml:\n- " + "\n- ".join(problems))
    s["_normalised"] = True
    return s


def merge_allowed(s: dict, doc: dict, where: str, problems: list):
    """An allowed-values file replaces a column's accepted values, so a new value is a config change:
        channel: {values: [Agency, Bancassurance], on_unknown: warn}    keep the row, report the value
        product_category: {values: [TERM, ULIP], on_unknown: reject}    reject the row
        renewal_mode: any                                                no check
    A plain list means on_unknown: reject."""
    for table, cols in (doc.get("allowed") or {}).items():
        if table not in s["tables"]:
            raise SystemExit(f"{where}: unknown table '{table}' (one of {list(s['tables'])})")
        spec = s["tables"][table]
        for col, entry in (cols or {}).items():
            if col not in spec["columns"]:
                raise SystemExit(f"{where}: {table} has no column '{col}'")
            if isinstance(entry, dict):
                values, mode = entry.get("values"), str(entry.get("on_unknown", "reject")).lower()
                if mode not in ("reject", "warn"):
                    raise SystemExit(f"{where}: {table}.{col}: on_unknown must be reject or warn, not '{mode}'")
            else:
                values, mode = entry, "reject"
            spec.setdefault("allowed", {}).pop(col, None)
            if values in (None, "any", []):
                continue
            spec["allowed"][col] = {"values": [str(v) for v in values], "on_unknown": mode}


def build_order(schema: dict) -> list:
    """Tables after the tables they refer to (so references are checked against clean rows)."""
    tables = schema["tables"]
    deps = {t: {r["to"].split(".")[0] for r in spec["references"].values()} - {t} for t, spec in tables.items()}
    order, seen = [], set()

    def visit(t, path):
        if t in seen:
            return
        if t in path:
            raise SystemExit(f"schema.yaml: tables refer to each other in a circle: {' -> '.join(path + [t])}")
        for p in sorted(deps[t], key=list(tables).index):
            visit(p, path + [t])
        seen.add(t)
        order.append(t)
    for t in tables:
        visit(t, [])
    return order


# --------------------------------------------------------------------------- reading bronze files
# A bronze file is CSV (.csv, .csv.gz) or Parquet (.parquet). Either way the engine sees every value as text, the
# way a delivered CSV has it, so every rule behaves the same: dates YYYY-MM-DD, whole numbers without ".0",
# Y/N for true/false (1/0 where the schema says bool01), "" for empty.
FILE_TYPES = (".csv", ".csv.gz", ".parquet")


def is_parquet(path: Path) -> bool:
    return Path(path).name.lower().endswith(".parquet")


def bronze_path(bronze: Path, source: str) -> Path:
    """The bronze file for a table: its `source` name, or the same name with another supported ending
    (Orders.parquet when the schema says Orders.csv), so a delivery can switch format without a change."""
    p = Path(bronze) / source
    if p.exists():
        return p
    name = Path(source).name
    stem = next((name[: -len(e)] for e in sorted(FILE_TYPES, key=len, reverse=True) if name.lower().endswith(e)),
                Path(source).stem)
    for e in FILE_TYPES:
        alt = p.with_name(stem + e)
        if alt.exists():
            return alt
    return p


def as_text(v, typ: str | None = None) -> str:
    """One value as a delivered CSV would have it."""
    from datetime import date as _date, datetime as _datetime
    from decimal import Decimal
    if v is None or v is pd.NaT:
        return ""
    if hasattr(v, "read"):                                          # database LOBs
        v = v.read()
    if isinstance(v, (bool, np.bool_)):
        return ("1" if v else "0") if typ == "bool01" else ("Y" if v else "N")
    if isinstance(v, (_datetime, pd.Timestamp)):
        if typ == "date" or (v.hour, v.minute, v.second, v.microsecond) == (0, 0, 0, 0):
            return v.date().isoformat()
        return v.isoformat(sep=" ")
    if isinstance(v, _date):
        return v.isoformat()
    if isinstance(v, Decimal):
        if v.is_nan():
            return ""
        return str(int(v)) if v == v.to_integral_value() else format(v.normalize(), "f")
    if isinstance(v, (float, np.floating)):
        if v != v:                                                  # NaN
            return ""
        return str(int(v)) if float(v).is_integer() else repr(float(v))
    if isinstance(v, (int, np.integer)):
        return str(int(v))
    if isinstance(v, bytes):
        return v.decode("utf-8", errors="replace")
    try:
        if pd.isna(v):
            return ""
    except (TypeError, ValueError):
        pass
    return str(v)


def _text_frame(df: pd.DataFrame, types: dict | None = None) -> pd.DataFrame:
    """A typed frame (Parquet) as text, column by column (fast paths for dates and whole numbers)."""
    types = types or {}
    out = {}
    for c in df.columns:
        s, typ = df[c], types.get(str(c).strip())
        if pd.api.types.is_datetime64_any_dtype(s):
            t = pd.to_datetime(s)
            if getattr(t.dt, "tz", None) is not None:
                t = t.dt.tz_localize(None)
            whole = typ == "date" or bool(((t.dt.normalize() == t) | t.isna()).all())
            out[c] = t.dt.strftime("%Y-%m-%d" if whole else "%Y-%m-%d %H:%M:%S").fillna("")
        elif pd.api.types.is_integer_dtype(s) and not pd.api.types.is_bool_dtype(s):
            out[c] = s.astype("Int64").astype("string").fillna("").astype(object)
        elif pd.api.types.is_string_dtype(s) and s.map(lambda x: x is None or isinstance(x, str)).all():
            out[c] = s.fillna("").astype(object)
        else:
            out[c] = s.map(lambda x, typ=typ: as_text(x, typ)).astype(object)
    text = pd.DataFrame(out, index=df.index).rename(columns=lambda c: str(c).strip())
    return text.astype(_csv_text_dtype())                     # exactly what read_csv(dtype=str) gives


def _csv_text_dtype():
    """The text dtype pandas gives a CSV read with dtype=str (object, or the string dtype in newer pandas)."""
    import io
    return pd.read_csv(io.StringIO("a\nx\n"), dtype=str)["a"].dtype


def read_text(path: Path, usecols=None, types: dict | None = None) -> pd.DataFrame:
    """A bronze file as text (only `usecols` when given: names, compared without surrounding spaces)."""
    path = Path(path)
    if is_parquet(path):
        cols = None
        if usecols is not None:
            want = {str(u).strip() for u in usecols}
            cols = [c for c in header(path, raw=True) if c.strip() in want]
        return _text_frame(pd.read_parquet(path, columns=cols), types)
    df = pd.read_csv(path, dtype=str, keep_default_na=False,
                     usecols=(lambda c: c.strip() in {str(u).strip() for u in usecols}) if usecols is not None else None)
    df.columns = [c.strip() for c in df.columns]
    return df


def header(path: Path, raw: bool = False) -> list[str]:
    """A bronze file's column names (stripped unless raw)."""
    path = Path(path)
    if is_parquet(path):
        import pyarrow.parquet as pq
        names = list(pq.read_schema(path).names)
    else:
        names = list(pd.read_csv(path, nrows=0, dtype=str).columns)
    return names if raw else [c.strip() for c in names]


def read_chunks(path: Path, rows: int, types: dict | None = None):
    """A bronze file as text, `rows` at a time, with one running row number (the index) across chunks."""
    path = Path(path)
    if not is_parquet(path):
        yield from pd.read_csv(path, dtype=str, keep_default_na=False, chunksize=rows)
        return
    import pyarrow.parquet as pq
    start = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=rows):
        df = batch.to_pandas()
        df.index = pd.RangeIndex(start, start + len(df))
        start += len(df)
        yield _text_frame(df, types)


def count_rows(path: Path) -> int:
    path = Path(path)
    if is_parquet(path):
        import pyarrow.parquet as pq
        return int(pq.ParquetFile(path).metadata.num_rows)
    first = header(path, raw=True)[:1]
    return sum(len(c) for c in pd.read_csv(path, dtype=str, usecols=first, chunksize=1_000_000))


def _types(spec: dict) -> dict:
    return {cs["from"]: cs.get("type") for cs in spec.get("columns", {}).values()}


def read_source(spec: dict, bronze: Path, table: str, log=print) -> tuple[pd.DataFrame, Path]:
    src = bronze_path(bronze, spec["source"])
    hint = spec.get("optional_hint") or f"add 'optional: true' to {table} in its schema.yaml"
    if not src.exists():
        if not spec.get("optional"):
            raise SystemExit(f"{spec['source']} is missing from {bronze}. If the data may come without it, {hint}")
        log(f"  note: {spec['source']} not delivered; {table} is optional, so it is built empty")
        return pd.DataFrame(columns=[cs["from"] for cs in spec["columns"].values()], dtype=str), src
    raw = read_text(src, types=_types(spec))
    if raw.empty:
        if not spec.get("optional"):
            raise SystemExit(f"{spec['source']} has no rows. If the data may come without it, {hint}")
        log(f"  note: {spec['source']} has no rows; {table} is optional, so it is built empty")
    return raw, src


# --------------------------------------------------------------------------- rules
def _value(out: pd.DataFrame, token: str):
    if token in out.columns:
        return out[token]
    try:
        return float(token)
    except ValueError:
        raise SystemExit(f"check: '{token}' is neither a column nor a number")


def check_violations(out: pd.DataFrame, rule: str) -> pd.Series:
    """Rows that break a rule. A rule only applies when its values are there."""
    m = re.fullmatch(r"\s*(\w+)\s+is\s+month_start\s*", rule)
    if m:
        c = pd.to_datetime(out[m.group(1)], errors="coerce")
        return (c.notna() & (c.dt.day != 1)).fillna(False).astype(bool)
    m = re.fullmatch(r"\s*(\w+)\s*(>=|<=|==|!=|>|<)\s*([\w.\-]+)\s*", rule)
    if not m:
        raise SystemExit(f"check '{rule}': write it as '<column> <op> <column or number>' or '<column> is month_start'")
    a, op, b = m.groups()
    left, right = _value(out, a), _value(out, b)
    ok = getattr(left, OPS[op])(right)
    both = left.notna() & (right.notna() if isinstance(right, pd.Series) else True)
    return (both & ~ok.fillna(True).astype(bool)).fillna(False).astype(bool)


# --------------------------------------------------------------------------- one table
def unknown_warning(col: str, counts: dict) -> str:
    vc = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return (f"{col}: {sum(counts.values()):,} row(s) kept with values not in the allowed list: "
            + ", ".join(f"'{k}' ({v:,})" for k, v in vc[:8]) + (f" and {len(vc) - 8} more" if len(vc) > 8 else ""))


def duplicate_mask(spec: dict, keys: pd.DataFrame) -> pd.Series:
    """Rows whose key repeats an earlier row's (keep_first) or any other row's (reject_all)."""
    out = pd.DataFrame({c: cast_column(prepared(keys[spec["columns"][c]["from"]], spec["columns"][c]),  # DS-LINKS
                                       spec["columns"][c]["type"])[0]
                        for c in spec["key"]}, index=keys.index)
    filled = out.notna().all(axis=1)
    keep = "first" if spec.get("duplicates", "keep_first") == "keep_first" else False
    return out.duplicated(spec["key"], keep=keep) & filled


def transform(table: str, spec: dict, raw: pd.DataFrame, parents: dict, ctx: dict,
              duplicates: pd.Series | None = None) -> tuple:
    """One table's silver rows, rejects (with reasons) and manifest entry. `duplicates`: the rows whose key
    repeats, worked out over the whole table when it is transformed in chunks."""
    missing = [cs["from"] for cs in spec["columns"].values() if cs["from"] not in raw.columns]
    if missing:
        raise SystemExit(f"{spec['source']}: missing expected columns {sorted(missing)}")
    known = {cs["from"] for cs in spec["columns"].values()}
    extra = [c for c in raw.columns if c not in known]
    out = pd.DataFrame(index=raw.index)
    reasons = pd.Series("", index=raw.index)
    warnings, unknown_values = [], {}

    def flag(mask, why):
        nonlocal reasons
        mask = pd.Series(mask, index=raw.index).fillna(False).astype(bool)
        reasons = reasons.where(~mask, reasons + why + "; ")

    for c, cs in spec["columns"].items():
        typed, bad = cast_column(prepared(raw[cs["from"]], cs), cs["type"])      # DS-LINKS: clean: code
        out[c] = typed
        flag(bad, f"{c}: not a {cs['type']}" if cs["type"] != "str" else f"{c}: unreadable")
        if cs.get("required"):
            flag(typed.isna() & ~bad, f"{c}: missing")
    if spec.get("keep_extra_columns", True):
        for c in extra:
            out[c], _ = cast_column(raw[c], "str")

    for c, a in (spec.get("allowed") or {}).items():
        odd = out[c].notna() & ~out[c].astype(str).isin(set(a["values"]))
        if a.get("on_unknown", "reject") == "reject":
            flag(odd, f"{c}: value not in allowed set")
        elif odd.any():
            vc = out.loc[odd, c].astype(str).value_counts()
            unknown_values[c] = {str(k): int(v) for k, v in vc.items()}
            warnings.append(unknown_warning(c, unknown_values[c]))

    key = spec["key"]
    if key:
        if duplicates is None:
            filled = out[key].notna().all(axis=1)
            keep = "first" if spec.get("duplicates", "keep_first") == "keep_first" else False
            duplicates = out.duplicated(key, keep=keep) & filled
        flag(duplicates.reindex(raw.index, fill_value=False), f"duplicate key {'+'.join(key)}")

    own = spec.get("clear_self_reference")
    if own and key:
        me = out[own].notna() & (out[own] == out[key[0]])
        if me.any():
            warnings.append(f"{int(me.sum())} rows refer to themselves in {own} (treated as the top of a chain): "
                            + ", ".join(out.loc[me, key[0]].astype(str).head(10)))
            out.loc[me, own] = None

    for d in spec.get("derived") or []:
        c = d["column"]
        if "map_from" in d:
            groups = (ctx.get("groups") or {}).get(c)
            if groups is None:
                f = Path(ctx.get("config_dir", ".")) / d["groups_file"]
                doc = yaml.safe_load(f.read_text(encoding="utf-8")) or {}
                groups = doc.get(d.get("groups_key", c + "s"), doc)
            group_of = {str(v): g for g, lst in groups.items() for v in lst}
            out[c] = out[d["map_from"]].map(group_of)
            flag(out[d["map_from"]].notna() & out[c].isna(), d.get("unmapped", f"{d['map_from']}: not mapped"))
        elif "equals" in d:
            src, val = d["equals"]
            out[c] = out[src] == val
        elif "in" in d:
            src, vals = d["in"]
            out[c] = out[src].isin(vals)
        elif "month_of" in d:
            out[c] = pd.to_datetime(out[d["month_of"]]).dt.to_period("M").dt.to_timestamp()
        elif "fiscal_year_of" in d:
            out[c] = fiscal_year(pd.to_datetime(out[d["fiscal_year_of"]]), int(d.get("start_month", 4)))
        else:
            raise SystemExit(f"{table}: derived column {c}: unknown kind {d}")

    for ch in spec.get("checks") or []:
        rule = ch if isinstance(ch, str) else ch["rule"]
        flag(check_violations(out, rule), (ch.get("message") if isinstance(ch, dict) else None) or f"breaks {rule}")

    for c, r in spec["references"].items():
        t2, k2 = r["to"].split(".")
        if t2 == table:                                   # a tree: a parent row of the same table
            valid = set(out.loc[reasons == "", k2].dropna())
            orphan = out[c].notna() & ~out[c].isin(valid) & (reasons == "")
            if r["orphans"] == "keep":
                if orphan.any():
                    warnings.append(f"{int(orphan.sum())} rows refer in {c} to a row not in the table (kept as the "
                                    f"top of their chain): " + ", ".join(
                                        (out.loc[orphan, key[0]].astype(str) + " -> "
                                         + out.loc[orphan, c].astype(str)).head(10)))
                continue
            flag(orphan, f"{c}: not found in {t2}")
            continue
        valid = set(parents[t2][k2].dropna()) if t2 in parents else set()
        orphan = out[c].notna() & ~out[c].isin(valid)
        if r["orphans"] == "keep":                        # DS-LINKS: keep the row; the apps show the code blank
            if orphan.any():
                warnings.append(f"{int(orphan.sum())} rows have a {c} not found in {t2} (kept: orphans: keep); "
                                f"{out.loc[orphan, c].nunique()} different codes")
            continue
        flag(orphan, f"{c}: not found in {t2}")

    rejected = reasons != ""
    rejects = raw[rejected].assign(reject_reason=reasons[rejected].str.rstrip("; "))
    clean = out[~rejected].reset_index(drop=True)
    for c in clean.columns:                               # plain calendar dates (Parquet / Delta date type)
        if pd.api.types.is_datetime64_any_dtype(clean[c]):
            clean[c] = clean[c].dt.date
    floats = [c for c, cs in spec["columns"].items() if cs["type"] == "float"]
    info = {"source_file": spec["source"], "rows_in": int(len(raw)), "rows_out": int(len(clean)),
            "rows_rejected": int(rejected.sum()), "ignored_source_columns": [] if spec.get("keep_extra_columns", True)
            else sorted(extra), "kept_extra_columns": sorted(extra) if spec.get("keep_extra_columns", True) else [],
            "warnings": warnings, "unknown_values": unknown_values,
            "columns": {c: str(clean[c].dtype) for c in clean.columns},
            "money_totals": {c: round(float(pd.to_numeric(clean[c]).sum()), 2) for c in floats}}
    return clean, rejects, info


# --------------------------------------------------------------------------- big tables, in chunks
CHUNK_ROWS = 500_000


def chunkable(table: str, spec: dict) -> bool:
    """Every rule works row by row, except duplicates (handled over the whole key) and references to rows of
    the same table (a tree: those tables are built whole; they are people or places, not events)."""
    same = any(r["to"].split(".")[0] == table for r in spec["references"].values())
    return not same and not spec.get("clear_self_reference")


def transform_file(table: str, spec: dict, src: Path, parents: dict, ctx: dict, chunk_rows: int,
                   log=print) -> tuple | None:
    """transform() over a big file chunk by chunk, with the same result. None when the file is small enough
    to read whole (or the table cannot be chunked)."""
    if not chunkable(table, spec) or not src.exists():
        return None
    types = _types(spec)
    reader = read_chunks(src, chunk_rows, types)
    first = next(reader, None)
    if first is None or len(first) < chunk_rows:
        return None
    reader.close()
    log(f"  {table}: large file, built in chunks of {chunk_rows:,} rows")
    head = [c.strip() for c in first.columns]
    key_from = [spec["columns"][c]["from"] for c in spec["key"]]
    dup = None
    if key_from:
        keys = read_text(src, usecols=key_from, types=types)
        dup = duplicate_mask(spec, keys)
        del keys
    cleans, rejects, infos = [], [], []
    for chunk in read_chunks(src, chunk_rows, types):
        chunk.columns = head
        clean, rej, info = transform(table, spec, chunk, parents, ctx,
                                     None if dup is None else dup.iloc[chunk.index[0]:chunk.index[-1] + 1])
        cleans.append(clean)
        rejects.append(rej)
        infos.append(info)
    clean = pd.concat(cleans, ignore_index=True)
    rej = pd.concat(rejects)
    unknown: dict = {}
    for i in infos:
        for c, counts in i["unknown_values"].items():
            for k, v in counts.items():
                unknown.setdefault(c, {})[k] = unknown.setdefault(c, {}).get(k, 0) + v
    unknown = {c: dict(sorted(v.items(), key=lambda kv: (-kv[1], kv[0]))) for c, v in unknown.items()}
    info = dict(infos[0])
    info.update(rows_in=sum(i["rows_in"] for i in infos), rows_out=len(clean),
                rows_rejected=sum(i["rows_rejected"] for i in infos), unknown_values=unknown,
                warnings=[unknown_warning(c, v) for c, v in unknown.items()],
                columns={c: str(clean[c].dtype) for c in clean.columns},
                money_totals={c: round(float(pd.to_numeric(clean[c]).sum()), 2) for c in info["money_totals"]})
    return clean, rej, info


# --------------------------------------------------------------------------- all tables
def build_silver(schema: dict, bronze: Path, ctx: dict | None = None, max_reject_rate: float | None = None,
                 log=print) -> tuple[dict, dict, dict]:
    """schema: normalised. Returns (tables, rejects, manifest) in memory; nothing is written."""
    ctx = ctx or {}
    if not schema.get("_normalised"):
        schema = normalise(schema, ctx.get("config_dir"))
    tables, rejects, manifest = {}, {}, {}
    for t in build_order(schema):
        spec = schema["tables"][t]
        chunk = int(schema.get("chunk_rows") or CHUNK_ROWS)
        done = transform_file(t, spec, bronze_path(bronze, spec["source"]), tables, ctx, chunk, log)
        if done:
            clean, rej, info = done
            src = bronze_path(bronze, spec["source"])
        else:
            raw, src = read_source(spec, Path(bronze), t, log)
            clean, rej, info = transform(t, spec, raw, tables, ctx)
            del raw
        info["source_sha256"] = sha256(src)
        # short aliases used by `workspace.py check`
        info.update(source=spec["source"], sha256=info["source_sha256"], bronze_rows=info["rows_in"],
                    silver_rows=info["rows_out"], rejected=info["rows_rejected"])
        tables[t], rejects[t], manifest[t] = clean, rej, info
        rate = info["rows_rejected"] / max(1, info["rows_in"])
        limit = schema.get("max_reject_rate", 0.01) if max_reject_rate is None else max_reject_rate
        log(f"  {t:<22} in {info['rows_in']:>9,}  out {info['rows_out']:>9,}  rejected {info['rows_rejected']:>6,} "
            f"({rate:.2%})  {'OK' if rate <= limit else 'TOO MANY REJECTS'}")
        if len(rej):
            for reason, n in rej["reject_reason"].str.split("; ").explode().value_counts().head(3).items():
                log(f"      {n:>6,} x {reason}")
        for w in info["warnings"]:
            log(f"      note: {w}")
    limit = schema.get("max_reject_rate", 0.01) if max_reject_rate is None else max_reject_rate
    over = [t for t, i in manifest.items() if i["rows_rejected"] / max(1, i["rows_in"]) > limit]
    if over:
        examples = {t: rejects[t]["reject_reason"].value_counts().head(3).to_dict() for t in over}
        raise SystemExit(f"{', '.join(over)}: more rows rejected than max_reject_rate ({limit:.2%}). Nothing written. "
                         f"Most common reasons: {examples}")
    return tables, rejects, manifest


def data_as_of(tables: dict, schema: dict):
    """The schema's as_of (table.column), else the latest date in any table."""
    ref = schema.get("as_of")
    if ref:
        t, c = ref.split(".")
        v = tables[t][c].dropna()
        return str(pd.Timestamp(max(v)).date()) if len(v) else None
    best = None
    for t, df in tables.items():
        for c, cs in schema["tables"][t]["columns"].items():
            if cs["type"] == "date" and len(df):
                v = df[c].dropna()
                if len(v):
                    m = max(v)
                    best = m if best is None or m > best else best
    return None if best is None else str(pd.Timestamp(best).date())


def money_totals(tables: dict, schema: dict) -> dict:
    return {f"{t}.{c}": round(float(pd.to_numeric(tables[t][c]).sum()), 2)
            for t in tables for c, cs in schema["tables"][t]["columns"].items() if cs["type"] == "float"}
