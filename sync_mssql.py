import argparse
import concurrent.futures
import json
import time
from dataclasses import dataclass
from typing import Any

import pyodbc

pyodbc.pooling = False

APP_NAME = "dbsync_mssql_sync"


@dataclass
class BulkLoadSession:
    original_recovery_model: str | None = None
    switched_to_simple: bool = False


@dataclass
class DbConfig:
    server: str
    port: int
    database: str
    auth_mode: str
    username: str | None = None
    password: str | None = None
    driver: str = "ODBC Driver 18 for SQL Server"
    encrypt: str = "yes"
    trust_server_certificate: str = "yes"
    timeout: int = 30


def load_config(config_path: str) -> dict[str, Any]:
    with open(config_path, "r", encoding="utf-8") as file:
        return json.load(file)


def build_connection_string(config: DbConfig, master_db: bool = False) -> str:
    database = "master" if master_db else config.database
    base = (
        f"DRIVER={{{config.driver}}};"
        f"SERVER={config.server},{config.port};"
        f"DATABASE={database};"
        f"Encrypt={config.encrypt};"
        f"TrustServerCertificate={config.trust_server_certificate};"
        f"Connection Timeout={config.timeout};"
        f"APP={APP_NAME};"
    )

    if config.auth_mode.lower() == "windows":
        return base + "Trusted_Connection=yes;"
    if config.auth_mode.lower() == "sql":
        if not config.username or not config.password:
            raise ValueError("SQL auth mode requires username and password.")
        return base + f"UID={config.username};PWD={config.password};"
    raise ValueError("auth_mode must be 'windows' or 'sql'.")


def get_connection(config: DbConfig, autocommit: bool = False, master_db: bool = False) -> pyodbc.Connection:
    conn_str = build_connection_string(config, master_db=master_db)
    return pyodbc.connect(conn_str, autocommit=autocommit)


def quote_name(identifier: str) -> str:
    return f"[{identifier.replace(']', ']]')}]"


def ensure_database_exists(target_cfg: DbConfig) -> None:
    with get_connection(target_cfg, autocommit=True, master_db=True) as conn:
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM sys.databases WHERE name = ?", target_cfg.database)
        exists = cur.fetchone() is not None
        if exists:
            print(f"[OK] Target database '{target_cfg.database}' already exists.")
            return

        db_name = quote_name(target_cfg.database)
        print(f"[INFO] Creating target database {db_name} ...")
        cur.execute(f"CREATE DATABASE {db_name};")
        print(f"[OK] Created target database {db_name}.")


def get_recovery_model(target_cfg: DbConfig) -> str | None:
    with get_connection(target_cfg, master_db=True) as conn:
        cur = conn.cursor()
        row = cur.execute("SELECT recovery_model_desc FROM sys.databases WHERE name = ?", target_cfg.database).fetchone()
        return row.recovery_model_desc if row else None


def set_recovery_model(target_cfg: DbConfig, model: str) -> None:
    with get_connection(target_cfg, autocommit=True, master_db=True) as conn:
        cur = conn.cursor()
        cur.execute(f"ALTER DATABASE {quote_name(target_cfg.database)} SET RECOVERY {model};")


def begin_bulk_load_session(target_cfg: DbConfig, optimize_for_bulk_load: bool) -> BulkLoadSession:
    session = BulkLoadSession()
    if not optimize_for_bulk_load:
        return session
    try:
        session.original_recovery_model = get_recovery_model(target_cfg)
        if session.original_recovery_model and session.original_recovery_model != "SIMPLE":
            print(
                f"[INFO] Switching recovery model for {target_cfg.database}: "
                f"{session.original_recovery_model} -> SIMPLE"
            )
            set_recovery_model(target_cfg, "SIMPLE")
            session.switched_to_simple = True
    except pyodbc.Error as exc:
        print(f"[WARN] Could not switch recovery model to SIMPLE: {exc}")
    return session


def end_bulk_load_session(target_cfg: DbConfig, session: BulkLoadSession) -> None:
    if not session.switched_to_simple or not session.original_recovery_model:
        return
    try:
        print(f"[INFO] Restoring recovery model to {session.original_recovery_model} ...")
        set_recovery_model(target_cfg, session.original_recovery_model)
    except pyodbc.Error as exc:
        print(f"[WARN] Could not restore recovery model: {exc}")


def terminate_app_sessions(target_cfg: DbConfig) -> None:
    try:
        with get_connection(target_cfg, autocommit=True, master_db=True) as conn:
            cur = conn.cursor()
            rows = cur.execute(
                """
                SELECT session_id
                FROM sys.dm_exec_sessions
                WHERE session_id <> @@SPID
                  AND program_name = ?
                """,
                APP_NAME,
            ).fetchall()
            session_ids = [int(row.session_id) for row in rows]
            if not session_ids:
                return
            print(f"[INFO] Closing {len(session_ids)} leftover app session(s)...")
            for session_id in session_ids:
                cur.execute(f"KILL {session_id};")
    except pyodbc.Error as exc:
        print(f"[WARN] Could not terminate leftover app sessions: {exc}")


def fetch_table_names(conn: pyodbc.Connection) -> list[tuple[str, str]]:
    sql = """
    SELECT s.name AS schema_name, t.name AS table_name
    FROM sys.tables t
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    WHERE t.is_ms_shipped = 0
    ORDER BY s.name, t.name;
    """
    cur = conn.cursor()
    rows = cur.execute(sql).fetchall()
    return [(row.schema_name, row.table_name) for row in rows]


def get_table_columns(conn: pyodbc.Connection, schema: str, table: str) -> list[dict[str, Any]]:
    sql = """
    SELECT
        c.column_id,
        c.name AS column_name,
        ty.name AS type_name,
        c.max_length,
        c.precision,
        c.scale,
        c.is_nullable,
        c.is_identity,
        CAST(ic.seed_value AS BIGINT) AS seed_value,
        CAST(ic.increment_value AS BIGINT) AS increment_value,
        c.is_computed,
        cc.definition AS computed_definition,
        cc.is_persisted,
        dc.definition AS default_definition
    FROM sys.columns c
    JOIN sys.types ty ON c.user_type_id = ty.user_type_id
    LEFT JOIN sys.identity_columns ic
        ON c.object_id = ic.object_id AND c.column_id = ic.column_id
    LEFT JOIN sys.computed_columns cc
        ON c.object_id = cc.object_id AND c.column_id = cc.column_id
    LEFT JOIN sys.default_constraints dc
        ON c.default_object_id = dc.object_id
    WHERE c.object_id = OBJECT_ID(?)
    ORDER BY c.column_id;
    """
    full_name = f"{quote_name(schema)}.{quote_name(table)}"
    cur = conn.cursor()
    rows = cur.execute(sql, full_name).fetchall()
    return [dict(zip([d[0] for d in cur.description], row)) for row in rows]


def get_primary_key(conn: pyodbc.Connection, schema: str, table: str) -> tuple[str, list[str]] | None:
    sql = """
    SELECT kc.name AS constraint_name, c.name AS column_name, ic.key_ordinal
    FROM sys.key_constraints kc
    JOIN sys.tables t ON kc.parent_object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    JOIN sys.index_columns ic
        ON ic.object_id = t.object_id AND ic.index_id = kc.unique_index_id
    JOIN sys.columns c
        ON c.object_id = t.object_id AND c.column_id = ic.column_id
    WHERE kc.type = 'PK' AND s.name = ? AND t.name = ?
    ORDER BY ic.key_ordinal;
    """
    cur = conn.cursor()
    rows = cur.execute(sql, schema, table).fetchall()
    if not rows:
        return None
    constraint_name = rows[0].constraint_name
    columns = [row.column_name for row in rows]
    return constraint_name, columns


def get_unique_constraints(conn: pyodbc.Connection, schema: str, table: str) -> list[tuple[str, list[str]]]:
    sql = """
    SELECT kc.name AS constraint_name, c.name AS column_name, ic.key_ordinal
    FROM sys.key_constraints kc
    JOIN sys.tables t ON kc.parent_object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    JOIN sys.index_columns ic
        ON ic.object_id = t.object_id AND ic.index_id = kc.unique_index_id
    JOIN sys.columns c
        ON c.object_id = t.object_id AND c.column_id = ic.column_id
    WHERE kc.type = 'UQ' AND s.name = ? AND t.name = ?
    ORDER BY kc.name, ic.key_ordinal;
    """
    cur = conn.cursor()
    rows = cur.execute(sql, schema, table).fetchall()
    grouped: dict[str, list[str]] = {}
    for row in rows:
        grouped.setdefault(row.constraint_name, []).append(row.column_name)
    return [(name, cols) for name, cols in grouped.items()]


def get_check_constraints(conn: pyodbc.Connection, schema: str, table: str) -> list[tuple[str, str]]:
    sql = """
    SELECT cc.name, cc.definition
    FROM sys.check_constraints cc
    JOIN sys.tables t ON cc.parent_object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    WHERE s.name = ? AND t.name = ?
    ORDER BY cc.name;
    """
    cur = conn.cursor()
    rows = cur.execute(sql, schema, table).fetchall()
    return [(row.name, row.definition) for row in rows]


def get_indexes(conn: pyodbc.Connection, schema: str, table: str) -> list[dict[str, Any]]:
    sql = """
    SELECT
        i.index_id,
        i.name AS index_name,
        i.is_unique,
        i.type_desc,
        i.filter_definition,
        c.name AS column_name,
        ic.key_ordinal,
        ic.is_included_column
    FROM sys.indexes i
    JOIN sys.tables t ON i.object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
    JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
    WHERE s.name = ? AND t.name = ?
      AND i.is_primary_key = 0
      AND i.is_unique_constraint = 0
      AND i.name IS NOT NULL
      AND i.type IN (1, 2)
    ORDER BY i.index_id, ic.is_included_column, ic.key_ordinal, ic.index_column_id;
    """
    cur = conn.cursor()
    rows = cur.execute(sql, schema, table).fetchall()
    grouped: dict[int, dict[str, Any]] = {}
    for row in rows:
        idx = grouped.setdefault(
            row.index_id,
            {
                "index_name": row.index_name,
                "is_unique": row.is_unique,
                "type_desc": row.type_desc,
                "filter_definition": row.filter_definition,
                "key_columns": [],
                "include_columns": [],
            },
        )
        if row.is_included_column:
            idx["include_columns"].append(row.column_name)
        else:
            idx["key_columns"].append(row.column_name)
    return list(grouped.values())


def get_foreign_keys(conn: pyodbc.Connection) -> list[dict[str, Any]]:
    sql = """
    SELECT
        fk.name AS fk_name,
        s_parent.name AS parent_schema,
        t_parent.name AS parent_table,
        c_parent.name AS parent_column,
        s_ref.name AS ref_schema,
        t_ref.name AS ref_table,
        c_ref.name AS ref_column,
        fkc.constraint_column_id,
        fk.delete_referential_action_desc AS on_delete,
        fk.update_referential_action_desc AS on_update
    FROM sys.foreign_keys fk
    JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
    JOIN sys.tables t_parent ON fk.parent_object_id = t_parent.object_id
    JOIN sys.schemas s_parent ON t_parent.schema_id = s_parent.schema_id
    JOIN sys.columns c_parent ON fkc.parent_object_id = c_parent.object_id AND fkc.parent_column_id = c_parent.column_id
    JOIN sys.tables t_ref ON fk.referenced_object_id = t_ref.object_id
    JOIN sys.schemas s_ref ON t_ref.schema_id = s_ref.schema_id
    JOIN sys.columns c_ref ON fkc.referenced_object_id = c_ref.object_id AND fkc.referenced_column_id = c_ref.column_id
    WHERE fk.is_ms_shipped = 0
    ORDER BY fk.name, fkc.constraint_column_id;
    """
    cur = conn.cursor()
    rows = cur.execute(sql).fetchall()
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in rows:
        fk_key = (row.parent_schema, row.parent_table, row.fk_name)
        fk = grouped.setdefault(
            fk_key,
            {
                "fk_name": row.fk_name,
                "parent_schema": row.parent_schema,
                "parent_table": row.parent_table,
                "ref_schema": row.ref_schema,
                "ref_table": row.ref_table,
                "parent_columns": [],
                "ref_columns": [],
                "on_delete": row.on_delete,
                "on_update": row.on_update,
            },
        )
        fk["parent_columns"].append(row.parent_column)
        fk["ref_columns"].append(row.ref_column)
    return list(grouped.values())


def build_type_definition(col: dict[str, Any]) -> str:
    type_name = col["type_name"].lower()
    max_length = col["max_length"]
    precision = col["precision"]
    scale = col["scale"]

    if type_name in {"varchar", "char", "varbinary", "binary"}:
        size = "MAX" if max_length == -1 else str(max_length)
        return f"{type_name.upper()}({size})"
    if type_name in {"nvarchar", "nchar"}:
        size = "MAX" if max_length == -1 else str(max_length // 2)
        return f"{type_name.upper()}({size})"
    if type_name in {"decimal", "numeric"}:
        return f"{type_name.upper()}({precision},{scale})"
    if type_name in {"datetime2", "time", "datetimeoffset"}:
        return f"{type_name.upper()}({scale})"
    return type_name.upper()


def build_create_table_sql(schema: str, table: str, columns: list[dict[str, Any]], pk: tuple[str, list[str]] | None) -> str:
    column_defs: list[str] = []
    for col in columns:
        col_name = quote_name(col["column_name"])
        if col["is_computed"]:
            persisted = " PERSISTED" if col["is_persisted"] else ""
            column_defs.append(f"{col_name} AS {col['computed_definition']}{persisted}")
            continue

        type_def = build_type_definition(col)
        nullable = "NULL" if col["is_nullable"] else "NOT NULL"
        identity = ""
        if col["is_identity"]:
            seed = int(col["seed_value"])
            inc = int(col["increment_value"])
            identity = f" IDENTITY({seed},{inc})"
        default = f" DEFAULT {col['default_definition']}" if col["default_definition"] else ""
        column_defs.append(f"{col_name} {type_def}{identity}{default} {nullable}")

    constraints = []
    if pk:
        constraint_name, pk_columns = pk
        cols = ", ".join(quote_name(col) for col in pk_columns)
        constraints.append(f"CONSTRAINT {quote_name(constraint_name)} PRIMARY KEY ({cols})")

    all_defs = column_defs + constraints
    defs_sql = ",\n    ".join(all_defs)
    return (
        f"CREATE TABLE {quote_name(schema)}.{quote_name(table)} (\n"
        f"    {defs_sql}\n"
        ");"
    )


def recreate_tables(source_conn: pyodbc.Connection, target_conn: pyodbc.Connection, tables: list[tuple[str, str]]) -> None:
    cur = target_conn.cursor()
    for schema, table in reversed(tables):
        cur.execute(f"IF OBJECT_ID('{schema}.{table}', 'U') IS NOT NULL DROP TABLE {quote_name(schema)}.{quote_name(table)};")
    target_conn.commit()

    for schema, table in tables:
        columns = get_table_columns(source_conn, schema, table)
        pk = get_primary_key(source_conn, schema, table)
        create_sql = build_create_table_sql(schema, table, columns, pk)
        cur.execute(f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) EXEC('CREATE SCHEMA {quote_name(schema)}');", schema)
        cur.execute(create_sql)

    target_conn.commit()


def create_deferred_objects(source_conn: pyodbc.Connection, target_conn: pyodbc.Connection, tables: list[tuple[str, str]]) -> None:
    cur = target_conn.cursor()
    for schema, table in tables:
        for uq_name, uq_columns in get_unique_constraints(source_conn, schema, table):
            uq_cols = ", ".join(quote_name(col) for col in uq_columns)
            cur.execute(
                f"ALTER TABLE {quote_name(schema)}.{quote_name(table)} "
                f"ADD CONSTRAINT {quote_name(uq_name)} UNIQUE ({uq_cols});"
            )

        for cc_name, cc_definition in get_check_constraints(source_conn, schema, table):
            cur.execute(
                f"ALTER TABLE {quote_name(schema)}.{quote_name(table)} "
                f"ADD CONSTRAINT {quote_name(cc_name)} CHECK {cc_definition};"
            )

    for fk in get_foreign_keys(source_conn):
        parent = f"{quote_name(fk['parent_schema'])}.{quote_name(fk['parent_table'])}"
        ref = f"{quote_name(fk['ref_schema'])}.{quote_name(fk['ref_table'])}"
        parent_cols = ", ".join(quote_name(col) for col in fk["parent_columns"])
        ref_cols = ", ".join(quote_name(col) for col in fk["ref_columns"])
        on_delete = f" ON DELETE {fk['on_delete']}" if fk["on_delete"] and fk["on_delete"] != "NO_ACTION" else ""
        on_update = f" ON UPDATE {fk['on_update']}" if fk["on_update"] and fk["on_update"] != "NO_ACTION" else ""
        cur.execute(
            f"ALTER TABLE {parent} ADD CONSTRAINT {quote_name(fk['fk_name'])} "
            f"FOREIGN KEY ({parent_cols}) REFERENCES {ref} ({ref_cols}){on_delete}{on_update};"
        )

    for schema, table in tables:
        for idx in get_indexes(source_conn, schema, table):
            unique = "UNIQUE " if idx["is_unique"] else ""
            clustered = "CLUSTERED" if idx["type_desc"] == "CLUSTERED" else "NONCLUSTERED"
            key_cols = ", ".join(quote_name(col) for col in idx["key_columns"])
            include_clause = ""
            if idx["include_columns"]:
                include_cols = ", ".join(quote_name(col) for col in idx["include_columns"])
                include_clause = f" INCLUDE ({include_cols})"
            filter_clause = f" WHERE {idx['filter_definition']}" if idx["filter_definition"] else ""
            cur.execute(
                f"CREATE {unique}{clustered} INDEX {quote_name(idx['index_name'])} "
                f"ON {quote_name(schema)}.{quote_name(table)} ({key_cols}){include_clause}{filter_clause};"
            )
    target_conn.commit()


def clear_target_tables(target_conn: pyodbc.Connection, tables: list[tuple[str, str]]) -> None:
    cur = target_conn.cursor()
    for schema, table in reversed(tables):
        cur.execute(f"DELETE FROM {quote_name(schema)}.{quote_name(table)};")
    target_conn.commit()


def set_all_constraints(target_conn: pyodbc.Connection, enabled: bool) -> None:
    cur = target_conn.cursor()
    if enabled:
        cur.execute("EXEC sp_msforeachtable 'ALTER TABLE ? WITH CHECK CHECK CONSTRAINT ALL';")
    else:
        cur.execute("EXEC sp_msforeachtable 'ALTER TABLE ? NOCHECK CONSTRAINT ALL';")
    target_conn.commit()


def copy_one_table(
    source_cfg: DbConfig,
    target_cfg: DbConfig,
    schema: str,
    table: str,
    chunk_size: int,
) -> tuple[str, int]:
    source_conn = get_connection(source_cfg)
    target_conn = get_connection(target_cfg)
    try:
        s_cur = source_conn.cursor()
        t_cur = target_conn.cursor()
        s_cur.execute(f"SELECT * FROM {quote_name(schema)}.{quote_name(table)};")
        columns = [col[0] for col in s_cur.description]

        if not columns:
            return f"{schema}.{table}", 0

        col_list = ", ".join(quote_name(c) for c in columns)
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = (
            f"INSERT INTO {quote_name(schema)}.{quote_name(table)} WITH (TABLOCK) "
            f"({col_list}) VALUES ({placeholders});"
        )

        identity_check_sql = """
        SELECT 1
        FROM sys.columns c
        JOIN sys.tables t ON c.object_id = t.object_id
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE s.name = ? AND t.name = ? AND c.is_identity = 1;
        """
        has_identity = t_cur.execute(identity_check_sql, schema, table).fetchone() is not None
        if has_identity:
            t_cur.execute(f"SET IDENTITY_INSERT {quote_name(schema)}.{quote_name(table)} ON;")
            target_conn.commit()

        t_cur.fast_executemany = True
        s_cur.arraysize = chunk_size
        total_rows = 0
        while True:
            rows = s_cur.fetchmany(chunk_size)
            if not rows:
                break
            t_cur.executemany(insert_sql, rows)
            total_rows += len(rows)

        if has_identity:
            t_cur.execute(f"SET IDENTITY_INSERT {quote_name(schema)}.{quote_name(table)} OFF;")
        target_conn.commit()
        return f"{schema}.{table}", total_rows
    finally:
        source_conn.close()
        target_conn.close()


def sync_programmable_objects(source_conn: pyodbc.Connection, target_conn: pyodbc.Connection) -> None:
    sql = """
    SELECT o.type, s.name AS schema_name, o.name, m.definition
    FROM sys.objects o
    JOIN sys.schemas s ON o.schema_id = s.schema_id
    JOIN sys.sql_modules m ON o.object_id = m.object_id
    WHERE o.type IN ('V', 'P', 'FN', 'IF', 'TF', 'TR')
      AND o.is_ms_shipped = 0
    ORDER BY CASE o.type
        WHEN 'FN' THEN 1 WHEN 'IF' THEN 1 WHEN 'TF' THEN 1
        WHEN 'V' THEN 2
        WHEN 'P' THEN 3
        WHEN 'TR' THEN 4
        ELSE 99 END;
    """
    drop_templates = {
        "V": "DROP VIEW IF EXISTS {obj};",
        "P": "DROP PROCEDURE IF EXISTS {obj};",
        "FN": "DROP FUNCTION IF EXISTS {obj};",
        "IF": "DROP FUNCTION IF EXISTS {obj};",
        "TF": "DROP FUNCTION IF EXISTS {obj};",
        "TR": "DROP TRIGGER IF EXISTS {obj};",
    }
    cur_s = source_conn.cursor()
    cur_t = target_conn.cursor()
    rows = cur_s.execute(sql).fetchall()
    for row in rows:
        object_name = f"{quote_name(row.schema_name)}.{quote_name(row.name)}"
        drop_sql = drop_templates[row.type].format(obj=object_name)
        cur_t.execute(drop_sql)
        cur_t.execute(row.definition)
    target_conn.commit()


def parse_db_config(raw: dict[str, Any]) -> DbConfig:
    return DbConfig(
        server=raw["server"],
        port=int(raw.get("port", 1433)),
        database=raw["database"],
        auth_mode=raw["auth_mode"],
        username=raw.get("username"),
        password=raw.get("password"),
        driver=raw.get("driver", "ODBC Driver 18 for SQL Server"),
        encrypt=raw.get("encrypt", "yes"),
        trust_server_certificate=raw.get("trust_server_certificate", "yes"),
        timeout=int(raw.get("timeout", 30)),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Fast MSSQL schema + data sync.")
    parser.add_argument("--config", default="sync_config.json", help="Path to config JSON file.")
    args = parser.parse_args()

    config = load_config(args.config)
    source_cfg = parse_db_config(config["source"])
    target_cfg = parse_db_config(config["target"])

    chunk_size = int(config.get("chunk_size", 5000))
    worker_count = int(config.get("workers", 4))
    recreate_target_tables = bool(config.get("recreate_target_tables", True))
    copy_objects = bool(config.get("copy_programmable_objects", False))
    optimize_for_bulk_load = bool(config.get("optimize_for_bulk_load", True))
    terminate_sessions_on_exit = bool(config.get("terminate_sessions_on_exit", True))

    started = time.time()
    tables: list[tuple[str, str]] = []
    total_rows = 0
    constraints_disabled = False
    print("[INFO] Ensuring target database exists...")
    ensure_database_exists(target_cfg)
    bulk_session = begin_bulk_load_session(target_cfg, optimize_for_bulk_load)

    try:
        with get_connection(source_cfg) as source_conn, get_connection(target_cfg) as target_conn:
            tables = fetch_table_names(source_conn)
            print(f"[INFO] Found {len(tables)} tables.")
            if recreate_target_tables:
                print("[INFO] Recreating target tables from source schema...")
                recreate_tables(source_conn, target_conn, tables)
            else:
                print("[INFO] Clearing target data in existing tables...")
                clear_target_tables(target_conn, tables)

            print("[INFO] Disabling constraints for faster load...")
            set_all_constraints(target_conn, enabled=False)
            constraints_disabled = True

            if copy_objects:
                print("[INFO] Syncing views/procedures/functions/triggers...")
                sync_programmable_objects(source_conn, target_conn)

        print(f"[INFO] Copying data with {worker_count} worker(s), chunk size {chunk_size}...")
        total_rows = 0
        completed_tables = 0
        total_tables = len(tables)
        with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as pool:
            futures = [
                pool.submit(copy_one_table, source_cfg, target_cfg, schema, table, chunk_size)
                for schema, table in tables
            ]
            for future in concurrent.futures.as_completed(futures):
                table_name, copied = future.result()
                total_rows += copied
                completed_tables += 1
                percent = (completed_tables / total_tables * 100) if total_tables else 100.0
                print(
                    f"[PROGRESS] {completed_tables}/{total_tables} ({percent:.1f}%) "
                    f"- {table_name}: {copied} row(s)"
                )

        with get_connection(source_cfg) as source_conn, get_connection(target_cfg) as target_conn:
            if recreate_target_tables:
                print("[INFO] Creating deferred constraints and indexes...")
                create_deferred_objects(source_conn, target_conn, tables)
            print("[INFO] Re-enabling constraints and validating data...")
            set_all_constraints(target_conn, enabled=True)
            constraints_disabled = False
    finally:
        if constraints_disabled:
            try:
                with get_connection(target_cfg) as target_conn:
                    print("[INFO] Re-enabling constraints after interrupted run...")
                    set_all_constraints(target_conn, enabled=True)
            except pyodbc.Error as exc:
                print(f"[WARN] Could not re-enable constraints automatically: {exc}")
        end_bulk_load_session(target_cfg, bulk_session)
        if terminate_sessions_on_exit:
            terminate_app_sessions(target_cfg)

    elapsed = time.time() - started
    print(f"[DONE] Synced {len(tables)} tables and {total_rows} rows in {elapsed:.1f}s.")


if __name__ == "__main__":
    main()
