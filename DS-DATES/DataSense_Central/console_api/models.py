"""The shapes the console API takes and gives (pydantic): checked on the way in, described on /docs."""
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class Table(BaseModel):
    """A table as the pages show it: column names, then rows in the same order."""
    columns: list[str]
    rows: list[list[Any]]


class SignInIn(BaseModel):
    username: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=1, max_length=200)


class PasswordIn(BaseModel):
    old: str = Field(min_length=1, max_length=200)
    new: str = Field(min_length=1, max_length=200)


class Dataset(BaseModel):
    id: str
    title: str


class Me(BaseModel):
    username: str
    name: str
    role: Literal["viewer", "editor", "owner"]
    must_change: bool
    can_edit: bool
    can_approve: bool = False                        # an owner: approves rules going live
    datasets: list[Dataset]
    default: Optional[str] = None


class Choice(BaseModel):
    id: str
    title: str


class Info(BaseModel):
    """What a dataset's pages need to draw their controls: dates, rules, entity types, periods."""
    dataset: str
    config_hash: str
    engine: str
    dates: list[str]
    latest: Optional[str] = None
    insights: list[Choice]
    entity_types: list[str]
    periods: list[str]
    store_ready: bool
    store_message: Optional[str] = None


class Summary(BaseModel):
    as_of: Optional[str] = None
    total: int = 0
    bad: int = 0
    good: int = 0
    new: int = 0
    by_insight: Optional[Table] = None
    by_entity_type: Optional[Table] = None


class Job(BaseModel):
    """The run or backfill started from the console: one at a time per dataset."""
    kind: Optional[str] = None
    label: Optional[str] = None
    started: Optional[str] = None
    finished: Optional[str] = None
    by: Optional[str] = None
    state: Literal["none", "running", "finished", "failed", "stopped"] = "none"
    log: str = ""


class RunsPage(BaseModel):
    summary: Summary
    history: Table
    job: Job
    data_last_date: Optional[str] = None       # DS-DATES: no run date may be later (unless allow_after_data)


class RunIn(BaseModel):
    as_of: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$",
                                 description="a date (YYYY-MM-DD); empty: the latest date in the data")
    allow_after_data: bool = False             # DS-DATES: a date after the last data date is refused unless true


class BackfillIn(BaseModel):
    date_from: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    date_to: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    allow_after_data: bool = False             # DS-DATES


class InsightsPage(BaseModel):
    as_of: Optional[str] = None
    total: int
    page: int
    size: int
    columns: list[str]
    rows: list[dict[str, Any]]


class InsightDetail(BaseModel):
    row: dict[str, Any]
    drivers: Table
    evidence: Table
    facts: dict[str, Any]
    definition: Optional[dict[str, Any]] = None
    metric_definition: Optional[dict[str, Any]] = None


class Activity(BaseModel):
    rows: list[dict[str, Any]]


# --------------------------------------------------------------------------- step 2: entities, scorecards, query
class Metric(BaseModel):
    id: str
    title: str
    unit: str
    ratio: bool


class EntityType(BaseModel):
    id: str
    kind: str
    within: Optional[str] = None


class Dimension(BaseModel):
    id: str
    title: str
    of: Optional[str] = None                        # a breakdown by the people under a tree entity


class Catalog(BaseModel):
    """What a dataset can be asked about: its metrics, entity types and dimensions (from its configuration)."""
    metrics: list[Metric]
    entity_types: list[EntityType]
    dimensions: list[Dimension]
    children: list[Dimension]
    periods: list[str]
    latest: Optional[str] = None


class EntityOption(BaseModel):
    id: str
    name: str
    label: Optional[str] = None
    depth: int = 0


class EntityOptions(BaseModel):
    as_of: Optional[str] = None
    entity_type: str
    kind: str
    rows: list[EntityOption]
    labels: list[str]


class EntityView(BaseModel):
    as_of: str
    entity_type: str
    entity_id: str
    name: str
    label: Optional[str] = None
    breadcrumb: list[str]
    card: Table
    child_type: Optional[str] = None
    children: Table
    insights: list[dict[str, Any]]


class Scorecard(BaseModel):
    as_of: Optional[str] = None
    entity_type: str
    period: str
    total: int
    table: Table


class EntityRef(BaseModel):
    type: str = Field(min_length=1, max_length=80)
    id: str = Field(min_length=1, max_length=200)


class QueryIn(BaseModel):
    metrics: list[str] = Field(min_length=1, max_length=12)
    by: list[str] = Field(default_factory=list, max_length=3)
    filters: dict[str, list[str]] = Field(default_factory=dict)
    entity: Optional[EntityRef] = None
    period: Optional[Literal["mtd", "qtd", "ytd"]] = "mtd"
    start: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    end: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    time_grain: Optional[Literal["day", "week", "month"]] = None
    top: Optional[int] = Field(default=None, ge=1, le=1000)


class Window(BaseModel):
    start: str
    end: str


class QueryOut(BaseModel):
    window: Window
    prior: Optional[Window] = None
    notes: list[str]
    table: Table                                   # formatted for reading
    data: Table                                    # the numbers as computed (CSV, sorting)
    chart: Optional[dict[str, Any]] = None
    evidence: dict[str, Any]


# --------------------------------------------------------------------------- step 3: configuration, rule lab
class Validation(BaseModel):
    errors: list[str]
    warnings: list[str]


class ConfigState(BaseModel):
    adopted: bool
    version: int | None = None             # the approved version in use
    active: int | None = None              # what ACTIVE.yaml names (differs from version after a fallback)
    last_good: int | None = None
    failed: list[int] = []
    pointer: str | None = None
    pending: list[str] = []                # files edited on disk that are not in use
    alerts: list[dict] = []
    approved_by: str | None = None
    approved_at: str | None = None


class ConfigPage(BaseModel):
    config_hash: str
    validation: Validation
    coverage: Table
    metrics: Table
    entity_types: Table
    data_files: Table
    files: list[str]
    history: Table                  # rule changes made in the Rule lab (rule, versions, backup)
    versions: Optional[Table] = None    # every approved version, whatever made it
    state: ConfigState


class ConfigFile(BaseModel):
    name: str
    text: str


class Rule(BaseModel):
    id: str
    title: str
    version: int
    metric: str
    detector: str
    status: Literal["live", "shadow", "off"] = "live"
    shadow_counted: Optional[int] = None             # daily runs counted in shadow mode (current version)
    shadow_needed: Optional[int] = None


class RuleText(BaseModel):
    id: str
    version: int
    yaml: str
    status: Literal["live", "shadow", "off"] = "live"
    base: str = ""                                   # the configuration this was read from: sent back with a change


class NewRuleChoices(BaseModel):
    metrics: list[Choice]
    detectors: list[Choice]


class NewRuleIn(BaseModel):
    id: str = Field(min_length=3, max_length=60, pattern=r"^[a-z][a-z0-9_]*$")
    yaml: str = Field(min_length=1, max_length=20000)
    as_of: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")


class NewRuleSave(BaseModel):
    id: str = Field(min_length=3, max_length=60, pattern=r"^[a-z][a-z0-9_]*$")
    yaml: str = Field(min_length=1, max_length=20000)
    reason: str = Field(min_length=3, max_length=300)
    base: Optional[str] = None


class DuplicateIn(BaseModel):
    new_id: str = Field(min_length=3, max_length=60, pattern=r"^[a-z][a-z0-9_]*$")
    title: str = Field(default="", max_length=200)
    reason: str = Field(min_length=3, max_length=300)
    base: Optional[str] = None


class StatusIn(BaseModel):
    status: Literal["off", "shadow"]
    reason: str = Field(min_length=3, max_length=300)
    base: Optional[str] = None


class ReasonIn(BaseModel):
    reason: str = Field(min_length=3, max_length=300)


class ExtendIn(BaseModel):
    runs: int = Field(ge=1, le=60)
    reason: str = Field(min_length=3, max_length=300)


class ApproveIn(BaseModel):
    confirm: str = Field(default="", max_length=60)   # a single owner approving their own request: the rule id


class RejectIn(BaseModel):
    note: str = Field(default="", max_length=300)


class RuleChanged(BaseModel):
    id: str
    version: Optional[int] = None
    status: Optional[str] = None
    config_version: Optional[int] = None
    approval_mode: Optional[str] = None
    shadow_runs: Optional[int] = None


class ShadowReview(BaseModel):
    id: str
    version: int
    status: str
    counted: int
    needed: int
    ready: bool
    fired_per_run: float
    runs: Table
    sample: Table


class Request(BaseModel):
    id: str
    state: str
    summary: str
    author: str
    reason: str
    created: str
    closed_by: Optional[str] = None
    closed_at: Optional[str] = None
    note: Optional[str] = None
    approval_mode: Optional[str] = None
    rule: Optional[str] = None
    op: Optional[str] = None                         # go_live, add_metric, add_dimension, ... (ui/definitions.py)
    subject: str = ""                                # the rule or item id (a single owner types it to confirm)
    you_can_approve: bool = False
    self_approval: bool = False                      # you would approve your own request (only owner): confirm


class RuleIn(BaseModel):
    yaml: str = Field(min_length=1, max_length=20000)
    as_of: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")


class RuleCheck(BaseModel):
    errors: list[str]
    line: Optional[int] = None                       # the YAML line that does not read, counted from 1


class Preview(BaseModel):
    errors: list[str]
    line: Optional[int] = None
    as_of: Optional[str] = None
    now: int = 0
    proposed: int = 0
    summary: Optional[Table] = None
    appear: Optional[Table] = None
    disappear: Optional[Table] = None
    unchanged: Optional[Table] = None
    shown_max: int = 500
    judged: int = 0                                  # entities the proposed rule could judge
    share: float = 0.0                               # the part of them it would fire for
    flood: bool = False                              # share above the console's rule_flood_share


class SaveIn(BaseModel):
    yaml: str = Field(min_length=1, max_length=20000)
    reason: str = Field(min_length=3, max_length=300)
    base: Optional[str] = None                       # RuleText.base: refused if someone else saved since


class Saved(BaseModel):
    id: str
    version: int
    backup: str
    config_version: int | None = None      # the new approved version of the folder (adopted folders)


# ---------------------------------------------------------------------- definitions (stage 2)
class MetricForm(BaseModel):
    id: str = Field(min_length=2, max_length=60)
    label: str = Field(default="", max_length=120)
    type: Literal["sum", "count", "count_distinct", "count_nonnull", "ratio"]
    fact: Optional[str] = Field(default=None, max_length=120)
    column: Optional[str] = Field(default=None, max_length=200)
    filter_column: Optional[str] = Field(default=None, max_length=200)
    filter_value: Optional[str] = Field(default=None, max_length=200)
    unit: Optional[str] = Field(default=None, max_length=20)
    polarity: Optional[str] = Field(default=None, max_length=20)
    numerator: Optional[str] = Field(default=None, max_length=60)
    denominator: Optional[str] = Field(default=None, max_length=60)
    scale: int = Field(default=1, ge=1, le=1000)
    volume: Optional[str] = Field(default=None, max_length=60)
    comparable: bool = True


class ChangeIn(BaseModel):
    """One change of definitions. add_metric: `metric`. add_dimension / add_entity_type: id, label, column (and for an
    entity type, within and dimensions). relabel / retire: section, id (and label). replace_file: file, text."""
    op: Literal["add_metric", "add_dimension", "add_entity_type", "relabel", "retire", "replace_file"]
    metric: Optional[MetricForm] = None
    id: Optional[str] = Field(default=None, max_length=60)
    label: Optional[str] = Field(default=None, max_length=120)
    column: Optional[str] = Field(default=None, max_length=200)
    within: Optional[str] = Field(default=None, max_length=60)
    dimensions: list[str] = Field(default_factory=list, max_length=40)
    section: Optional[Literal["metrics", "dimensions", "entity_types"]] = None
    file: Optional[str] = Field(default=None, max_length=40)
    text: Optional[str] = Field(default=None, max_length=300000)


class ProposeIn(BaseModel):
    change: ChangeIn
    reason: str = Field(min_length=3, max_length=300)


class DefChoices(BaseModel):
    facts: list[str]
    tables: dict[str, list[str]]
    metrics: list[dict]
    units: list[str]
    aggs: list[str]
    polarities: list[str]
    dimensions: list[Choice]
    entity_types: list[dict]
    files: list[str]
    version: Optional[int] = None


class ChangeCheck(BaseModel):
    errors: list[str]
    summary: str = ""
    used_by: list[str] = []


class MetricValues(BaseModel):
    errors: list[str] = []
    as_of: Optional[str] = None
    unit: Optional[str] = None
    empty: bool = False
    entity_type: Optional[str] = None
    periods: Optional[Table] = None
    entities: Optional[Table] = None


class RequestPreview(BaseModel):
    op: Optional[str] = None
    summary: str = ""
    problems: list[str] = []
    values: Optional[MetricValues] = None
    diff: str = ""


class FileText(BaseModel):
    name: str
    text: str
    version: Optional[int] = None


# --------------------------------------------------------------------------- the Data model page (DS-LINKS)
class RelationshipsIn(BaseModel):
    """relationships.yaml as text: tried (nothing saved) or saved by an owner."""
    text: str = Field(max_length=200_000)


class LinkCheckIn(BaseModel):
    """One proposed link: child table.column and master table.column."""
    child: str = Field(min_length=3, max_length=200, pattern=r"^[^.]+\..+$")
    master: str = Field(min_length=3, max_length=200, pattern=r"^[^.]+\..+$")
