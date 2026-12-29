"""How the tables of a dataset link up, and why a link is or is not made (DS-LINKS, 2026-12-29).

One place for the setup assistant (onboard), the command line (python -m dsc links) and the console's Data model
page, so all three give the same answer:

    report(tables, joins, trees)      every link made, every near-miss with its reasons, and why a table has no key
    check_link(by, "t.c", "t2.c2")    one proposed link measured: codes found, rows found, after clean-up, problems
    relationships.yaml                what a person decided: the main fact, keys, links, the reporting line.
                                      onboard uses it as given and only guesses what it does not say.

Only names, counts, shares and the SHAPES of codes (digits as 9, letters as A) are reported, never a value.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import yaml

WRITTEN_BLANKS = {"nan", "none", "null", "na", "n/a", "#n/a", "-", "<na>", "nat"}
REL_FILE = "relationships.yaml"
REL_KEYS = ("main", "dates", "keys", "links", "reporting_line", "not_links", "guess_others", "min_match")
NEAR = 0.5                         # a column whose codes are at least this much found is worth explaining


# --------------------------------------------------------------------------- codes
def text(s: pd.Series) -> pd.Series:
    """Codes as text, the way a join compares them (blanks left out)."""
    s = s.dropna()
    if pd.api.types.is_float_dtype(s) and len(s) and (s % 1 == 0).all():
        s = s.astype("int64")                       # a float column of whole numbers reads 12345, not 12345.0
    s = s.astype(str).str.strip()
    return s[s != ""]


def clean(s: pd.Series) -> pd.Series:
    """Codes as one spelling (the Pipeline's `clean: code`): trimmed, written-out blanks gone, 12345.0 -> 12345."""
    s = s.dropna().astype(str).str.strip()
    s = s[~s.str.lower().isin(WRITTEN_BLANKS) & (s != "")]
    return s.str.replace(r"^(-?\d+)\.0+$", r"\1", regex=True)


def shape(v: str) -> str:
    return re.sub(r"[A-Za-z]+", "A", re.sub(r"\d+", "9", str(v)))


def _low(name: str) -> str:
    return re.sub(r"_+", "_", re.sub(r"[^a-z0-9_]+", "_", re.sub(r"([a-z0-9])([A-Z])", r"\1_\2",
                                                                    str(name).strip()).lower())).strip("_")


def named_alike(a: str, b: str) -> bool:
    a, b = _low(a), _low(b)
    return a == b or a.endswith(b) or b.endswith(a)


# --------------------------------------------------------------------------- keys
def key_problems(t, col: str) -> list[str]:
    """Why `col` cannot be `t`'s key (empty: it can)."""
    s = t.df[col]
    n = len(s)
    filled = s.notna() & (s.astype(str).str.strip() != "")
    out = []
    if n and not filled.all():
        out.append(f"{1 - filled.mean():.1%} of its rows are blank ({int((~filled).sum()):,} rows): a row with no "
                   "code can't be linked")
    v = s[filled].astype(str).str.strip()
    dups = int(v.duplicated().sum())
    if dups:
        out.append(f"{dups:,} codes repeat ({v[v.duplicated(keep=False)].nunique():,} different codes): a linked row "
                   "would be counted more than once")
    return out


def key_report(t) -> dict:
    """The table's key, or why none was found, with the columns that came closest."""
    if t.key:
        return {"table": t.name, "key": t.key, "problems": []}
    if t.role == "fact" or t.date:
        return {"table": t.name, "key": None, "fact": True, "near": [],
                "problems": ["a table of events with a date (a fact): it needs no key; it links out to its masters"]}
    near = []
    for c, col in t.cols.items():
        if col.kind not in ("id", "number", "category", "text", "name") or col.distinct < 2:
            continue
        filled = 1 - col.nulls
        uniq = col.distinct / max(1, round(filled * len(t.df)))
        if uniq >= 0.9 and filled >= 0.5:
            near.append({"column": c, "filled": round(filled, 4), "unique": round(min(uniq, 1.0), 4),
                         "problems": key_problems(t, c)})
    near.sort(key=lambda x: (-x["unique"], -x["filled"]))
    return {"table": t.name, "key": None, "near": near[:3],
            "problems": [] if near else ["no column is close to unique: is it a table of events (a fact)?"]}


# --------------------------------------------------------------------------- one link
def check_link(by: dict, child: str, parent: str) -> dict:
    """One proposed link (`child`: table.column, `parent`: table.column), measured. `ok` when it can be used."""
    ct, cc = child.split(".", 1)
    pt, pc = parent.split(".", 1)
    for t, c in ((ct, cc), (pt, pc)):
        if t not in by:
            return {"from": child, "to": parent, "ok": False, "problems": [f"no table {t}"]}
        if c not in by[t].df.columns:
            return {"from": child, "to": parent, "ok": False, "problems": [f"{t} has no column {c}"]}
    if ct == pt and cc == pc:
        return {"from": child, "to": parent, "ok": False, "problems": ["a column can't link to itself"]}
    C, P = by[ct].df[cc], by[pt].df[pc]
    cv, pv = text(C), text(P)
    keys = set(pv)
    distinct = cv.drop_duplicates()
    found = float(distinct.isin(keys).mean()) if len(distinct) else 0.0
    rows_found = float(cv.isin(keys).mean()) if len(cv) else 0.0
    cleaned = clean(C).drop_duplicates()
    found_clean = float(cleaned.isin(set(clean(P))).mean()) if len(cleaned) else 0.0
    blank = 1 - len(cv) / len(C) if len(C) else 0.0
    missing = distinct[~distinct.isin(keys)]
    out = {"from": child, "to": parent, "codes": int(len(distinct)), "found": round(found, 4),
           "rows_found": round(rows_found, 4), "found_after_cleanup": round(found_clean, 4),
           "blank": round(blank, 4), "types": [str(C.dtype), str(P.dtype)],
           "missing_shapes": {k: int(v) for k, v in missing.map(shape).value_counts().head(5).items()},
           "master_problems": key_problems(by[pt], pc), "problems": [], "warnings": []}
    if not len(cv):
        out["problems"].append(f"{child} is blank on every row")
    if out["master_problems"]:
        out["problems"].append(f"{parent} can't be {pt}'s key: " + "; ".join(out["master_problems"]))
    if found_clean > found + 0.05:
        out["problems"].append(f"the codes are written differently: {found:.1%} found as they are, "
                               f"{found_clean:.1%} after clean-up (spaces, 12345.0, 'nan'). Set clean: code on both "
                               "columns in the Pipeline's schema.yaml and rebuild")
    if str(C.dtype) != str(P.dtype) and found < 0.5:
        out["problems"].append(f"the types differ ({C.dtype} / {P.dtype}): make both text in schema.yaml")
    if len(cv) and found < 0.5 and not out["problems"]:
        out["problems"].append(f"only {found:.1%} of its codes are in {parent}: probably not the same codes")
    if 0.5 <= found < 1:
        out["warnings"].append(f"{1 - found:.1%} of its codes ({int(len(missing)):,}) are not in {parent}; "
                               f"{1 - rows_found:.1%} of its rows count under a blank {pt}. Add the missing codes to "
                               "the master, or map them to an Unknown row")
    if blank > 0:
        out["warnings"].append(f"{blank:.1%} of {child} is blank: those rows count under a blank {pt}")
    out["ok"] = not out["problems"] and found >= 0.5
    return out


# --------------------------------------------------------------------------- every link
def unique_columns(t) -> list[str]:
    """Columns that could be a master's key: unique wherever filled (blanks allowed, to explain them). Read from the
    profile's distinct counts, so nothing is scanned again."""
    n = len(t.df)
    return [c for c, col in t.cols.items() if col.kind not in ("flag", "date") and col.distinct >= 2
            and col.distinct >= round((1 - col.nulls) * n)]


def _codes(s: pd.Series, limit: int = 5000) -> list[str]:
    """Up to `limit` different codes of a column, as text (de-duplicated before they are turned into text)."""
    return list(dict.fromkeys(text(s.dropna().drop_duplicates().head(limit * 2))))[:limit]


def _whole(s: pd.Series) -> bool:
    v = pd.to_numeric(s.dropna().head(2000), errors="coerce").dropna()
    return bool(len(v)) and bool((v % 1 == 0).all())


def report(tables: list, joins: dict, trees: dict, min_match: float = 0.98, declared: dict | None = None,
           hits: dict | None = None, excluded: set | None = None, guessing: bool = True) -> dict:
    """Links made (declared or guessed, with their match), near-misses with their reasons, and the keys."""
    declared = declared or {}
    hits = hits or {}
    by = {t.name: t for t in tables}
    made = []
    for child, ptable in joins.items():
        p = by[ptable]
        made.append({"from": child, "to": f"{ptable}.{p.key}", "source": "declared" if child in declared else
                     "guessed", "found": round(float(hits.get(child, 0.0)), 4)})
    for t, c in trees.items():
        made.append({"from": f"{t}.{c}", "to": f"{t}.{by[t].key}", "source": "declared" if f"{t}.{c}" in declared
                     else "guessed", "reporting_line": True})
    done = set(joins) | {f"{t}.{c}" for t, c in trees.items()}
    masters = [(p, pc) for p in tables for pc in unique_columns(p)]
    sets: dict = {}

    def master_set(p, pc) -> set:                     # built once, only for masters a column might link to
        k = (p.name, pc)
        if k not in sets:
            sets[k] = set(text(p.df[pc]))
        return sets[k]

    refused = []
    for t in tables:
        for c, col in t.cols.items():
            here = f"{t.name}.{c}"
            if here in done or c == t.key or col.kind in ("flag", "date") or col.distinct < 2:
                continue
            if col.kind == "number" and not _whole(t.df[c]):
                continue                                  # an amount, not a code
            vals = _codes(t.df[c])
            if not vals:
                continue
            quick = vals[:200]
            for p, pc in masters:
                if p is t and pc == c:
                    continue
                alike = named_alike(c, pc)
                if p.key != pc and ("name" in _low(pc) or p.cols[pc].kind == "name"):
                    continue                              # a name column is never a master's key: not worth listing
                if not alike and p.cols[pc].distinct < 0.5 * len(vals):
                    continue                              # far fewer codes than this column has: not its master
                S = master_set(p, pc)
                if sum(v in S for v in quick) / len(quick) < (NEAR if alike else 0.85):
                    continue
                hit = sum(v in S for v in vals) / len(vals)
                if hit < NEAR or (not alike and hit < 0.9) or (p is t and not alike and hit < 0.95):
                    continue
                reasons = []
                if p.key != pc:
                    kp = key_problems(p, pc)
                    reasons.append(f"{p.name}.{pc} is not {p.name}'s key" + (": " + "; ".join(kp) if kp else
                                                                               f" (its key is {p.key})" if p.key
                                                                               else ""))
                if hit <= min_match:
                    reasons.append(f"{hit:.1%} of its codes found (needs over {min_match:.0%})")
                if not alike and hit < 1:
                    reasons.append("the names differ, so a guess needs every code found")
                elif not alike and col.kind == "id" and len(vals) <= 5:
                    reasons.append(f"the names differ and {c} has only {len(vals)} different codes, too few to "
                                   "be sure from the values alone: declare it under links if it is one")
                elif not alike and col.kind != "id":
                    reasons.append(f"the names differ and {c} has only {col.distinct:,} different values, so it is "
                                   "not taken for a code: declare it under links if it is one")
                if not reasons:
                    reasons.append("listed under not_links" if here in (excluded or ()) else
                                   "not listed under links (guess_others: false)" if not guessing else
                                   "another link from this column was chosen")
                refused.append({"from": here, "to": f"{p.name}.{pc}", "found": round(hit, 4), "reasons": reasons})
    refused.sort(key=lambda r: -r["found"])
    keys = [key_report(t) for t in tables]
    return {"made": made, "refused": refused[:60], "keys": keys}


def lines(rep: dict) -> list[str]:
    """The report as plain lines (REVIEW.md and the command line)."""
    out = ["Links made:"]
    out += [f"  {m['from']} -> {m['to']}" + ("  (reporting line)" if m.get("reporting_line") else
                                             f"  {m['found']:.1%} of codes found" if m.get("found") else "")
            + ("  [declared]" if m["source"] == "declared" else "") for m in rep["made"]] or ["  none"]
    out += ["", "Links NOT made, and why:"]
    out += [f"  {r['from']} -> {r['to']}  ({r['found']:.1%} found): " + "; ".join(r["reasons"])
            for r in rep["refused"]] or ["  none"]
    nokey = [k for k in rep["keys"] if not k["key"] and not k.get("fact")]
    out += ["", "Tables with no key (nothing can link to them):"]
    for k in nokey:
        if k.get("near"):
            for n in k["near"]:
                out.append(f"  {k['table']}.{n['column']}: " + ("; ".join(n["problems"]) or "unique and filled"))
        else:
            out.append(f"  {k['table']}: " + "; ".join(k["problems"]))
    if not nokey:
        out.append("  none")
    return out


# --------------------------------------------------------------------------- relationships.yaml
TEMPLATE = """# What the setup assistant must use instead of guessing (python -m dsc onboard reads this file).
# Edit it, then draft again: python -m dsc onboard --data <gold folder> --out <this workspace> --preview --force
# Every link: child_table.column: master_table.column. The master column becomes the master's key, so it must be
# filled on every row and unique. Column names may differ; the codes must be the same.
"""


def parse(text: str) -> dict:
    """relationships.yaml as a dict, its shape checked (tables and columns are checked against the data later)."""
    try:
        doc = yaml.safe_load(text or "") or {}
    except yaml.YAMLError as e:
        raise ValueError(f"not valid YAML: {e}") from e
    if not isinstance(doc, dict):
        raise ValueError("relationships.yaml must be a mapping (main:, keys:, links: ...)")
    bad = [k for k in doc if k not in REL_KEYS]
    if bad:
        raise ValueError(f"unknown entries {bad}: use {', '.join(REL_KEYS)}")
    for k in ("dates", "keys", "links", "reporting_line"):
        if not isinstance(doc.get(k) or {}, dict):
            raise ValueError(f"{k}: must be a mapping (table: column, or table.column: table.column)")
    if not isinstance(doc.get("not_links") or [], list):
        raise ValueError("not_links: must be a list of table.column")
    for child, parent in (doc.get("links") or {}).items():
        if "." not in str(child) or "." not in str(parent):
            raise ValueError(f"links: write {child}: {parent} as table.column: table.column")
    mm = doc.get("min_match")
    if mm is not None and not (isinstance(mm, (int, float)) and 0.5 <= mm <= 1):
        raise ValueError("min_match: a share between 0.5 and 1, e.g. 0.95")
    return doc


def load_file(path: Path) -> dict | None:
    p = Path(path)
    return parse(p.read_text(encoding="utf-8")) if p.exists() else None


def apply_declared(tables: list, rel: dict) -> list[str]:
    """Set the declared dates and keys (a link's master column becomes its key). Returns the problems; nothing
    is guessed here."""
    by = {t.name: t for t in tables}
    problems = []

    def col(ref: str, what: str):
        t, _, c = str(ref).partition(".")
        if t not in by:
            problems.append(f"{what}: no table {t} (tables: {', '.join(by)})")
            return None, None
        if c not in by[t].df.columns:
            problems.append(f"{what}: {t} has no column {c}")
            return None, None
        return by[t], c

    for t, c in (rel.get("dates") or {}).items():
        tb, c = col(f"{t}.{c}", "dates")
        if tb:
            if tb.cols[c].kind != "date":
                problems.append(f"dates: {t}.{c} is not a date column (YYYY-MM-DD)")
            else:
                tb.date = c
                ser = pd.to_datetime(tb.df[c], errors="coerce").dropna()
                tb.monthly = bool(len(ser) and (ser.dt.day == 1).mean() > 0.99)
    wanted: dict = {}
    for t, c in (rel.get("keys") or {}).items():
        wanted.setdefault(t, set()).add(c)
    for child, parent in (rel.get("links") or {}).items():
        t, _, c = str(parent).partition(".")
        wanted.setdefault(t, set()).add(c)
    for t, cs in wanted.items():
        if len(cs) > 1:
            problems.append(f"{t}: links point at different columns ({', '.join(sorted(cs))}); a table has one key")
            continue
        tb, c = col(f"{t}.{next(iter(cs))}", "keys")
        if tb:
            kp = key_problems(tb, c)
            if kp:
                problems.append(f"{t}.{c} can't be {t}'s key: " + "; ".join(kp) + ". Fix it in the Pipeline "
                                f"(make it the key in schema.yaml, so blank and repeated codes are rejected), or "
                                "choose another column")
            else:
                tb.key = c
    for t, c in (rel.get("reporting_line") or {}).items():
        col(f"{t}.{c}", "reporting_line")
    for ref in rel.get("not_links") or []:
        col(ref, "not_links")
    for child in rel.get("links") or {}:
        col(child, "links")
    m = rel.get("main")
    if m and m not in by:
        problems.append(f"main: no table {m}")
    return problems


def declared_joins(tables: list, rel: dict) -> tuple[dict, dict, list[str], list[str], dict]:
    """The declared links as onboard's joins (child.column -> master table) and trees: (joins, trees, problems,
    notes, match shares). A link with too few codes found is a problem; missing codes and blanks are notes."""
    by = {t.name: t for t in tables}
    joins, trees, problems, notes, hits = {}, {}, [], [], {}
    for child, parent in (rel.get("links") or {}).items():
        child, parent = str(child), str(parent)
        r = check_link(by, child, parent)
        if "codes" not in r or r["master_problems"]:
            continue                                    # a missing table, column or key: apply_declared said why
        if r["found"] < 0.5:
            problems.append(f"links: {child} -> {parent}: " + "; ".join(r["problems"] or
                                                                       [f"only {r['found']:.1%} of codes found"]))
            continue
        joins[child] = parent.split(".")[0]
        hits[child] = r["found"]
        notes += [f"{child} -> {parent}: {w}" for w in r["problems"] + r["warnings"]]
    for t, c in (rel.get("reporting_line") or {}).items():
        if t in by and by[t].key and c in by[t].df.columns:
            trees[t] = c
        elif t in by and not by[t].key:
            problems.append(f"reporting_line: {t} needs a key first (keys: {t}: <its code column>)")
    return joins, trees, problems, notes, hits


def draft_text(review: dict, main: str) -> str:
    """A relationships.yaml from what onboard decided, for a person to confirm or change."""
    links = {m["from"]: m["to"] for m in review["link_report"]["made"] if not m.get("reporting_line")}
    tree = {m["from"].split(".")[0]: m["from"].split(".", 1)[1] for m in review["link_report"]["made"]
            if m.get("reporting_line")}
    doc = {"main": main, "links": links, "reporting_line": tree, "not_links": [], "guess_others": True}
    body = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=110)
    near = [f"#   {r['from']}: {r['to']}    ({r['found']:.1%} found: {'; '.join(r['reasons'])})"
            for r in review["link_report"]["refused"][:15]]
    tail = ("\n# Links the assistant did NOT make (move one under links: to make it, once its problem is fixed):\n"
            + "\n".join(near) + "\n") if near else ""
    return TEMPLATE + "\n" + body + tail
