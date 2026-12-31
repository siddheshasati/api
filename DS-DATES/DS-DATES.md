# DS-DATES: runs never go past the data (31 Dec 2026)

Install after DS-LINKS. Every changed line is tagged `DS-DATES`. The rules read only dates and today's date; no
dataset or table is named in the code.

## What changes

| Rule | Where | Before | Now |
|---|---|---|---|
| A run date after the last date in the data is refused | `dsc/run.py`, `dsc/__main__.py` (run, backfill) | Ran, and compared days with no data against full days last month: every unit looked like a drop ("AP Rs 0, -100.0%") | Refused with the reason. `--allow-after-data` runs it anyway |
| The same in the console | `ui/console.py`, `console_api/app.py`, `models.py`, `Runs.jsx` | Any date could be picked | The date pickers stop at the last data date, shown beside them; the API refuses a later date (`allow_after_data: true` to force) |
| "Today" in the data ignores rows dated after today | `dsc/source.py`, `dsc/sql.py` (`latest_date`) | The latest date of the main fact, even in the future | The latest date on or before today; the latest of all when every row is in the future. A run notes how many rows are dated after today |
| A future-dated main fact is pointed out | `dsc/onboard.py` (`main_notes`), REVIEW.md, the Data model page | Nothing said | "fact_X has N% of its rows dated after today: it is the main fact. If it is not the table your business is counted on, set main: in relationships.yaml" |

**Not changed:** how the main fact is chosen. It is still the fact with the most rows; `main:` in
`relationships.yaml` or `--main` names another.

A refused date is not the configuration's fault, so it never triggers the fall-back to the last good version and
never rolls an approved config back.

## Examples

```
python -m dsc --config workspaces\insurance\config run --as-of 2026-11-13
ERROR: the data ends on 2026-10-31, so a run for 2026-11-13 would compare days with no data against the same days
last month, and every unit would look like a drop. Run without a date (the latest date in the data), or with a date
up to 2026-10-31. To run anyway: --allow-after-data
```

Backfills are checked before any date runs: `backfill --from 2026-12-01 --to 2026-12-31` with data up to 18 Dec is
refused; end it on 18 Dec.

## Files

`DataSense_Central/`: `dsc/source.py`, `dsc/sql.py`, `dsc/run.py`, `dsc/__main__.py`, `dsc/onboard.py`,
`ui/console.py`, `ui/datamodel.py`, `console_api/app.py`, `console_api/models.py`,
`console_web/src/pages/Runs.jsx`, `tests/test_dates.py` (new), and `console_web/dist/` built with your build.mjs (no
Node.js needed). `DS-DATES.patch` shows the changes against DS-LINKS.

## Install

1. Back up those files and `console_web\dist\`.
2. Copy the zip's `DataSense_Central\` over yours; restart the console; Ctrl+F5 in the browser.
3. `.venv\Scripts\python -m pytest tests\test_dates.py -q` → 5 passed.
