"""Read the tables, add derived columns, and build one wide table per fact.

A wide table has the fact's rows with every column the configuration needs from that fact
and from the dimensions it joins to. Columns are named  table.column  so nothing collides.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from .config import Config, ConfigError, split_ref


def _read(path: Path) -> pd.DataFrame:
    from .io import read_table
    return read_table(path)                          # a gold Delta table, or a Parquet / CSV file


class Source:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.tables: dict[str, pd.DataFrame] = {}
        self.fingerprint: dict[str, dict] = {}

    def empty_facts(self) -> list:
        """Fact tables (tables with a date) that have no rows, e.g. an extract delivered without targets."""
        return [t for t, spec in self.cfg.tables.items() if "date" in spec and t in self.tables
                and len(self.tables[t]) == 0]

    # ------------------------------------------------------------------ load
    def load(self) -> "Source":
        for t, spec in self.cfg.tables.items():
            p = self.cfg.table_path(t)
            df = _read(p)
            df.columns = [c.strip() for c in df.columns]
            if "key" in spec:
                dupes = df[spec["key"]].duplicated().sum()
                if dupes:
                    raise ConfigError(f"table '{t}': key '{spec['key']}' has {dupes} duplicate values")
            if "date" in spec:
                d = pd.to_datetime(df[spec["date"]], errors="coerce")
                bad = int(d.isna().sum())
                if bad:
                    raise ConfigError(f"table '{t}': {bad} rows have an empty or unreadable {spec['date']}")
                if spec.get("date_grain") == "month":
                    d = d.dt.to_period("M").dt.start_time
                df[spec["date"]] = d.dt.normalize()
            self.tables[t] = df
            st = p.stat()
            self.fingerprint[t] = {"file": p.name, "rows": len(df), "bytes": st.st_size,
                                   "modified": pd.Timestamp(st.st_mtime, unit="s").isoformat(timespec="seconds")}
        return self

    def latest_date(self) -> date:
        """DS-DATES (2026-12-31): the latest date of the main fact on or before today (rows dated in the future, such
        as due or renewal dates, don't move "today"); the latest date of all when every row is in the future."""
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        d = self.tables[f][self.cfg.tables[f]["date"]]
        upto = d[d <= pd.Timestamp(date.today())]
        return (upto.max() if len(upto.dropna()) else d.max()).date()

    def rows_after_today(self) -> int:
        """DS-DATES: rows of the main fact dated after today (reported, never counted as "today")."""
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        return int((self.tables[f][self.cfg.tables[f]["date"]] > pd.Timestamp(date.today())).sum())

    # ------------------------------------------------------------------ derived columns
    def add_derived(self, as_of: date) -> "Source":
        for name, d in (self.cfg.source.get("derived") or {}).items():
            df = self.tables[d["table"]]
            src = df[d["from"]]
            if "map" in d:
                mapping = {str(k): v for k, v in d["map"].items()}
                df[name] = src.astype("string").str.strip().map(mapping).fillna(d.get("default"))
            elif "bins" in d:
                num = pd.to_numeric(src, errors="coerce")
                df[name] = pd.cut(num, bins=[float(b) for b in d["bins"]], labels=d["labels"], right=False).astype("string")
            elif "age_bands" in d:
                dob = pd.to_datetime(src, errors="coerce")
                age = (pd.Timestamp(as_of) - dob).dt.days / 365.25
                df[name] = pd.cut(age, bins=[float(b) for b in d["age_bands"]], labels=d["labels"], right=False).astype("string")
        return self

    # ------------------------------------------------------------------ wide tables
    def wide(self, fact: str, needed: set[str]) -> pd.DataFrame:
        """The fact joined to the dimensions it reaches, keeping only `needed` columns (table.column)."""
        order, parent_of, keep = join_plan(self.cfg, fact, needed)

        def cols_of(t: str) -> list[str]:
            return [c for c in self.tables[t].columns if f"{t}.{c}" in keep]

        out = self.tables[fact][cols_of(fact)].add_prefix(f"{fact}.")
        for t in order:                                        # parents after their children
            child, col = parent_of[t]
            key = self.cfg.tables[t]["key"]
            right = self.tables[t][list(dict.fromkeys([key] + cols_of(t)))].add_prefix(f"{t}.")
            out = out.merge(right, how="left", left_on=f"{child}.{col}", right_on=f"{t}.{key}")
        return out

    # ------------------------------------------------------------------ small tables
    def frame(self, table: str, cols: list[str]) -> pd.DataFrame:
        """Some columns of a (small) table, e.g. a tree's nodes."""
        return self.tables[table][[c for c in cols if c in self.tables[table].columns]].copy()

    def values(self, table: str, col: str) -> list[str]:
        """The distinct non-blank values of one column, as text, sorted (pick lists, voice hints)."""
        if table not in self.tables or col not in self.tables[table]:
            return []
        return sorted(str(v) for v in self.tables[table][col].dropna().unique())

    def distinct(self, table: str, cols: list[str]) -> pd.DataFrame:
        """Distinct combinations of some columns, as text, rows with a blank left out."""
        return self.tables[table][cols].dropna().astype(str).drop_duplicates()

    def first_date(self) -> date:
        f = self.cfg.source.get("primary_fact") or self.cfg.facts[0]
        return self.tables[f][self.cfg.tables[f]["date"]].min().date()

    def close(self):
        pass

    # ------------------------------------------------------------------ tree
    def tree(self, et: dict) -> pd.DataFrame:
        """Nodes of a tree entity type: id, parent, name, label, depth, path (root .. node)."""
        return build_tree(self.tables[et["table"]], et, self.cfg.tables[et["table"]]["key"])


def join_plan(cfg: Config, fact: str, needed: set[str]) -> tuple[list[str], dict, set[str]]:
    """How to join `fact` to the tables holding the `needed` columns.

    Returns (tables to join, parents after their children; {table: (child table, child column)};
    the table.column refs to keep: needed + join columns + the fact's date). Both engines use it.
    """
    reach = cfg.reachable(fact)
    needed = {r for r in needed if split_ref(r)[0] in reach}
    want_tables = {split_ref(r)[0] for r in needed} | {fact}
    edges = [(c, col, p) for c, col, p in cfg.join_edges() if c in reach and p in reach]
    parent_of: dict[str, tuple[str, str]] = {}
    for t in reach[1:]:                                  # first edge that reaches t (breadth-first)
        for c, col, p in edges:
            if p == t and (c == fact or c in parent_of):
                parent_of[t] = (c, col)
                break
    path_tables: set[str] = set()
    for t in want_tables - {fact}:
        while t != fact:
            path_tables.add(t)
            t = parent_of[t][0]
    keep = needed | {f"{c}.{col}" for t, (c, col) in parent_of.items() if t in path_tables}
    if "date" in cfg.tables[fact]:                      # a dimension table (no date) works too
        keep |= {f"{fact}.{cfg.tables[fact]['date']}"}
    order = [t for t in reach[1:] if t in path_tables]
    return order, {t: parent_of[t] for t in order}, keep


def build_tree(df: pd.DataFrame, et: dict, key: str) -> pd.DataFrame:
    """Nodes of a tree entity type from its table: id, parent, name, label, depth, path (root .. node)."""
    t = et["table"]
    nodes = pd.DataFrame({
        "entity_id": df[key].astype(str),
        "parent_id": df[et["parent"]].where(df[et["parent"]].notna(), None),
        "entity_name": df[et["name"]] if et.get("name") else df[key],
        "label": df[et["label"]] if et.get("label") else "",
    })
    parent = dict(zip(nodes.entity_id, nodes.parent_id))
    known = set(parent)
    paths: dict[str, list[str]] = {}
    for n in nodes.entity_id:
        path, cur, seen = [], n, set()
        while cur is not None and cur in known:
            if cur in seen:
                raise ConfigError(f"tree '{t}': reporting loop involving {cur}")
            seen.add(cur)
            path.append(cur)
            p = parent[cur]
            cur = p if isinstance(p, str) and p else None
        paths[n] = path[::-1]
    nodes["path"] = nodes.entity_id.map(paths)
    nodes["depth"] = nodes.path.map(len) - 1
    nodes["parent_id"] = nodes.parent_id.where(nodes.parent_id.isin(known), None)
    return nodes.set_index("entity_id", drop=False)


def bridge(nodes: pd.DataFrame, scope: str, own: str) -> pd.DataFrame:
    """One row per (node, entity it counts towards, the entity's child on the way down or `own`)."""
    pairs = []
    for n, path in nodes["path"].items():
        if scope == "self":
            pairs.append((n, n, own))
            continue
        for i, a in enumerate(path):
            pairs.append((n, a, path[i + 1] if i + 1 < len(path) else own))
    return pd.DataFrame(pairs, columns=["node", "entity_id", "child"])


def open_source(cfg: Config):
    """The data source for this configuration's compute engine (source.yaml `compute.engine`)."""
    from .sql import SqlSource, engine_settings
    s = engine_settings(cfg)
    return Source(cfg) if s["engine"] == "pandas" else SqlSource(cfg, s)


def tree_explode(node_ids: pd.Series, nodes: pd.DataFrame, scope: str, own: str) -> pd.DataFrame:
    """For each row (by its node id), one row per entity it counts towards.

    Returns columns: row (position in node_ids), entity_id, child (the entity's direct child
    on the path down to the row's node, or `own` when the row is the entity's own).
    """
    pmap = bridge(nodes, scope, own)
    rows = pd.DataFrame({"row": np.arange(len(node_ids)), "node": node_ids.to_numpy()})
    return rows.merge(pmap, on="node", how="inner")[["row", "entity_id", "child"]]
