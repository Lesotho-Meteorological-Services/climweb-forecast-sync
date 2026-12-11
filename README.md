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
  empty files and bad dates are reported as errors and nothing is posted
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
| `files` | Run date (earliest forecast date), row count and dates of the files on the LMS server, and when they were checked |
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

## Requirements

- Python 3.9+
- `requests`
- SSH key-based access from the sync host to the LMS server

Install dependencies:

```bash
python3 -m pip install -r requirements.txt