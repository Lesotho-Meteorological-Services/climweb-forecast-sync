# ClimWeb Forecast Sync

Utility to sync cleaned LMS forecast files into ClimWeb Forecast Manager.

## What it supports

- Hourly forecasts only
- Daily forecasts only
- Both hourly and daily forecasts
- Optional city-name mapping before posting to ClimWeb
- Optional city filtering so only selected locations are published
- Safe handling of missing numeric placeholders such as `**`
- Skip-daily-overlap mode to avoid daily/hourly collisions in Forecast Manager
- Checks each file before posting: damaged files (e.g. NUL bytes from a half-written copy),
  empty files and bad dates are reported as errors and nothing is posted; a file with the
  same town and hour listed twice with different values, or (hourly) a town missing some of
  the 24 hours, is not posted (see "Files that aren't posted")
- Never posts days already past, nor anything from a model run older than
  `--max-run-age-days` (default 2)
- Writes a status file for the CSIS portal's MET Norway fallback and its dashboard panel

## LMS source files

By default the utility pulls these cleaned files from the LMS server:

- `/home/lmsnwp/DA/Met_App/Output/HrlyFcWx.csv`
- `/home/lmsnwp/DA/Met_App/Output/DailyFcWx.csv`

## Included configuration

- `config/city_mapping_districts_plus_special.csv`
- `config/allowed_cities_districts_plus_special.txt`
- `deploy/climweb_forecast_sync.env.example`
- `deploy/systemd/climweb-forecast-sync.service`
- `deploy/systemd/climweb-forecast-sync.timer`

## Included city mapping

The packaged mapping converts LMS input names to ClimWeb names like this:

- `Maseru (Maseru District)` -> `Maseru`
- `Maseru (Berea Distict)` -> `Berea`
- `Mafeteng` -> `Mafeteng`
- `Mohale's Hoek` -> `Mohale's Hoek`
- `Quthing` -> `Quthing`
- `Qacha's Nek` -> `Qacha's Nek`
- `Mokhotlong` -> `Mokhotlong`
- `Thaba-Tseka` -> `Thaba-Tseka`
- `Leribe` -> `Leribe`
- `Butha-Buthe (Butha-Buthe District)` -> `Butha-Buthe`
- `Moshoeshoe` -> `Moshoeshoe I`
- `oxbowd` -> `Oxbow`
- `Semonkong` -> `Semonkong`

## Status file and stale runs

With `--status-file` (or `LMS_STATUS_FILE` in the env file) every run writes a JSON file:

| Key | Meaning |
|---|---|
| `last_attempt`, `last_success`, `last_posted` | When the sync last ran, last ran without errors, last posted something |
| `last_error` | `{at, message}` of the last failed run (`null` after a successful one) |
| `in_progress_since` | Set while a run is going |
| `files` | For each file on the LMS server: run date, row count, dates, hash, the day it first appeared (`first_seen`), and why it wasn't posted (`rejected`, else `null`); plus when they were checked |
| `daily_runs`, `hourly_runs` | For each forecast date, the LMS model run that last posted it and when (kept 14 days) |

The CSIS portal (`share.csis.gov.ls`) uses `daily_runs`/`hourly_runs` to tell a current LMS
forecast from an old one: it keeps LMS forecasts whose run is at most 2 days old and fills
everything else with MET Norway forecasts. On deployment it points at the folder the portal's
container mounts:

```
LMS_STATUS_FILE=/home/csis/climweb/climweb/tmp/csis-forecast/lms_status.json
```

The file is only written by real runs (not `--dry-run`). When the files haven't changed, the
run records are filled in from the state file, so records survive a lost status file.
Writing it never makes the sync fail. Other settings read from the environment:
`LMS_MAX_RUN_AGE_DAYS` (default 2) and `LMS_TIMEZONE` (default `Africa/Maseru`, which decides
"today").

### Run date

A file's run date is its earliest forecast date, but never later than the day the file first
appeared (`first_seen`, kept while the file's hash is unchanged). The daily file starts
tomorrow, so its run is the day it appeared, not its first forecast date. If the status file is
lost, `first_seen` restarts at the day of the next run.

### Files that aren't posted

Every run checks the files before posting, on the towns the portal shows:

- The same town and hour (hourly) or day (daily) listed twice with **different** values. An
  identical repeated row is fine.
- Hourly: a town without all 24 hours (00:00 to 23:00) of a date.

A file that fails is not posted at all, so the forecast already on the portal stays and the
portal's MET Norway fallback fills any gaps. The other file is still posted. The run logs
`ERROR: Hourly file HrlyFcWx.csv not posted: ...`, records the reason in `files.<kind>.rejected`
and still counts as completed (exit 0, `last_success` set), so `last_error` stays for real
failures such as the portal rejecting a payload. The check repeats every hour while the file
is on the LMS server; the portal's dashboard panel shows the reason.

This was added after the 11:00 hourly file of 11 Dec 2026, in which every town had only 12
hours, each listed twice with different values. Posting it replaced the full forecast already
on the portal with half a day for each town.

## Requirements

- Python 3.9+
- `requests`
- SSH key-based access from the sync host to the LMS server

Install dependencies:

```bash
python3 -m pip install -r requirements.txt