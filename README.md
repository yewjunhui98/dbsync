# MSSQL Fast Sync (Schema + Data)

This Python CLI syncs a source SQL Server database to a local SQL Server database faster than manual "Generate Scripts" by:

- auto-creating the target database if it does not exist
- recreating target table schema from source metadata (columns, PK/UQ/FK, checks, indexes)
- bulk-copying data in parallel with chunked inserts (`fast_executemany`)
- deferring FK/UQ/check/index creation until after data load for faster ingest
- printing per-table progress while syncing

## 1) Prerequisites

- Python 3.10+
- SQL Server ODBC driver: **ODBC Driver 18 for SQL Server**
- Network access from your machine to the source server

Install dependencies:

```bash
pip install -r requirements.txt
```

## 2) Configure

Copy `sync_config.sample.json` to `sync_config.json` and edit it.

### Authentication modes

- `auth_mode: "windows"`  
  Uses `Trusted_Connection=yes` (Windows integrated authentication)
- `auth_mode: "sql"`  
  Uses `username` + `password`

You can set source and target independently to either mode.

## 3) Run

```bash
python sync_mssql.py --config sync_config.json
```

## 4) Main config options

- `recreate_target_tables`:
  - `true`: drops/recreates all target tables from source schema (fastest and cleanest)
  - `false`: keeps table schema and only clears/reloads data
- `copy_programmable_objects`:
  - `true`: also sync views/procedures/functions/triggers
  - `false`: tables + data only
- `optimize_for_bulk_load`:
  - `true`: temporarily switches target DB recovery model to `SIMPLE` during load, then restores it
  - `false`: leaves recovery model unchanged
- `terminate_sessions_on_exit`:
  - `true`: kills leftover sessions created by this script's app name on target server
  - `false`: leaves any idle script sessions as-is
- `chunk_size`: rows per insert batch (try 2000~20000)
- `workers`: parallel table copy worker count (start with 4~6, raise carefully)

## Notes

- If your local DB has foreign keys to external DBs or custom dependencies, use `recreate_target_tables: false`.
- Keep credentials out of source control.
- If recovery model switching is blocked by permissions, the script continues and logs a warning.



USE master;
SELECT 
  s.session_id,
  s.login_name,
  s.host_name,
  s.program_name,
  s.status
FROM sys.dm_exec_sessions s
WHERE s.session_id <> @@SPID
AND EXISTS (
  SELECT 1
  FROM sys.dm_tran_locks l
  WHERE l.request_session_id = s.session_id
    AND l.resource_database_id = DB_ID('somedb')
);

USE master;
ALTER DATABASE [somedb] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
DROP DATABASE [somedb];
