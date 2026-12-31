# DS-LINKS: linking tables you can see, check and decide (29 Dec 2026)

Real data rarely links on the first try: codes written differently (`12345` / `12345.0`), different types, masters with
blank or repeated codes, a few codes missing from a master, different column names, the wrong main table. Until now
the setup assistant guessed silently and said nothing about what it refused. This change makes every link visible,
explained and decidable, from the command line and from the console.

Every changed line is tagged `DS-LINKS` (search for it). Without a `relationships.yaml` and without `clean: code`,
everything works as before.

## The four parts

| # | Where | What it does |
|---|---|---|
| 1 | Central `dsc/links.py`, `onboard.py` | Every link not made is listed with its reason (in `REVIEW.md` and in `python -m dsc links`), and every table with no key says why (blanks, repeats) |
| 2 | Central `relationships.yaml` | A person declares the main fact, keys, links and the reporting line; onboard uses them as given and only guesses the rest |
| 3 | Pipeline `schema.yaml` | `clean: code` tidies codes before they are read; the draft sets it on key and link columns and gives both ends the same type; `orphans: keep` now works on every reference |
| 4 | Central console, **Data model** page | Tables, links made, links not made and why, a check of any link, the relationships editor, and a draft with the new links in a separate folder |

## 1. Why a link is not made

```
.venv\Scripts\python -m dsc links --data ..\DataSense_Pipeline\data\realinsurance\gold
```

Prints the main fact, the links made (with the % of codes found), every link not made with its reason, and the tables
with no key. For example:

```
Links NOT made, and why:
  fact_login.EMP -> dim_emp.EMP  (100.0% found): dim_emp.EMP is not dim_emp's key: 10.0% of its rows are blank ...
  fact_login.PRODUCT_ID -> dim_product.P_PRODUCT_ID  (97.1% found): 97.1% of its codes found (needs over 98%)
```

Check one link before deciding:

```
.venv\Scripts\python -m dsc links --data ..\DataSense_Pipeline\data\realinsurance\gold --check fact_login.EMP=dim_emp.EMP
```

It reports the codes found as they are and after clean-up, the rows found, blanks, both types, the shapes of the codes
not found (`9.9` = written as a decimal), and what stops it. Only names, counts and shapes are printed, never a value.

`onboard` writes the same report into `REVIEW.md` (sections "Links not made, and why" and "Tables with no key").

## 2. relationships.yaml (in the workspace folder, beside `config/`)

```yaml
main: fact_login                  # the main fact: its date decides "today"
dates:                            # optional: a fact's date column
  fact_login: LOGIN_DATE
keys:                             # optional: a table's key (a link's master column becomes its key anyway)
  dim_emp: EMP
links:                            # child_table.column: master_table.column (names may differ)
  fact_login.EMP: dim_emp.EMP
  fact_login.PRODUCT_ID: dim_product.P_PRODUCT_ID
  fact_login.BRANCH_CODE: dim_branch.BRANCH_CODE
reporting_line:                   # a table pointing at itself: who reports to whom
  dim_emp: MANAGER_CODE
not_links: [fact_login.PT]        # never link these columns
guess_others: true                # also guess links not listed (false: only these)
min_match: 0.95                   # optional, for the guesses
```

- The first `onboard` on a workspace writes a drafted `relationships.yaml` from what it found. Edit it, then draft
  again: from then on it is used as given and never overwritten. `--relationships <file>` uses another file;
  `--no-relationships` ignores it.
- A declared link needs at least half of its codes found. Missing codes and blanks are noted in `REVIEW.md`: those rows
  still count in every total, under a blank.
- **A declared key with blank or repeated codes is refused**, with the fix. Central would otherwise count a linked row
  twice, or merge every person with no code into one. Fix it in the Pipeline: make the column the key in
  `schema.yaml`, so those rows are rejected with the reason (or have the codes filled at the source).

## 3. Pipeline: `clean: code` and matching types

```yaml
  fact_login:
    columns:
      EMP: {type: str, clean: code}
    references:
      EMP: {to: dim_emp.EMP, orphans: keep}
```

- `clean: code`: spaces around a code go; `nan`, `None`, `NULL`, `NA`, `#N/A`, `-` become empty; `12345.0` becomes
  `12345`. Leading zeros and letters are kept.
- `workspace.py draft` now treats a column with the **same name in two tables** (EMP and EMP) as a possible code, compares
  codes after clean-up, sets `type: str` and `clean: code` on both ends of every key and link, and prints the links it
  did not draft with their match.
- `orphans: keep` now works on every reference (it used to work only on the reporting line): the row stays, the build
  counts it as a warning, and the apps show the code blank. Without it, the row is rejected (as before).

## 4. The console's Data model page

`python -m console_api serve`, then **Data model** in the menu (after Configuration).

- **Tables**: role (main fact, fact, master), rows, key or date; a master with no key is marked.
- **Links made**, with the codes found and how each was made (guessed, in use, declared).
- **Links not made, and why**: **Use** adds it to the file (disabled while the master's key is broken); **Never** puts
  the column under `not_links`.
- **Check a link**: pick any two columns; **Add this link** when it can be used.
- **relationships.yaml**: main fact, guess the rest or not, reporting line; the file is written from the choices.
  **Try it** shows the page with it, saving nothing. **Save** (owners) checks it first and keeps the old file in
  `relationships_history/`.
- **Draft it** (owners) runs the setup assistant with the saved file in `workspaces/<dataset>_draft`, with a preview.
  The draft appears as its own dataset in the console, to compare.

**Nothing on this page changes the configuration in use.** When the draft is right, make it live on the command line
(the page shows the command): `onboard --out workspaces\<dataset> --force`, then `config submit` if the configuration
is adopted. That replaces the five config files: copy a tuned `insights.yaml` first.

The first visit reads up to 1,000,000 rows of every gold table, which can take a minute on large data; it is kept until
a file in the gold folder changes, or **Read the data again**.

## Files

| Project | File | |
|---|---|---|
| Pipeline | `src/pipeline/engine.py` | `clean: code`, `orphans: keep` on every reference |
| Pipeline | `src/pipeline/workspace.py` | the draft: shared-name codes, same types, near-links printed |
| Pipeline | `tests/test_links_clean.py` | new |
| Central | `dsc/links.py` | new: reports, link check, relationships.yaml |
| Central | `dsc/onboard.py` | `structure()`; declared links; float codes read as whole numbers when guessing; guessing about 40 times faster (each master's codes read once: 70 s to 1.7 s on the insurance test data, same links) |
| Central | `dsc/__main__.py` | `onboard --relationships / --no-relationships`; `links` command |
| Central | `ui/datamodel.py` | new: the page's logic |
| Central | `console_api/app.py`, `console_api/models.py` | `/api/v1/ds/<dataset>/datamodel` (+ `/try`, `/check`, `/save`, `/draft`) |
| Central | `console_web/src/pages/DataModel.jsx` | new: the page |
| Central | `console_web/src/main.jsx` | the page in the menu |
| Central | `tests/test_links.py`, `tests/test_console_datamodel.py` | new |
| Central | `tests/test_onboard_real_shape.py` | from DS-FIX-MINMATCH (unchanged) |

`onboard.py` and `__main__.py` also hold the DS-FIX-MINMATCH change (`--main`, `--min-match`) you already have.

## Install

1. Back up the files above.
2. Copy the zip's `DataSense_Pipeline\` and `DataSense_Central\` folders over yours.
3. Build the console's pages: `cd DataSense_Central\console_web`, `npm run build` (the zip has no built `app.js`).
4. Tests: in each project, `.venv\Scripts\python -m pytest tests -q`.
