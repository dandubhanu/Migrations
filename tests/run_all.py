import decimal
import json
import logging
import os
import platform
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path

import oracledb
import pandas as pd
import pyarrow as pa
import snowflake.connector
from dotenv import load_dotenv
from snowflake.connector.pandas_tools import write_pandas

ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = ROOT / "results"
RESULTS_DIR.mkdir(exist_ok=True)


def get_oracle_conn():
    host = os.environ["ORACLE_HOST"]
    port = int(os.environ.get("ORACLE_PORT", "1521"))
    service = os.environ["ORACLE_SERVICE"]
    user = os.environ["ORACLE_USER"]
    password = os.environ["ORACLE_PASSWORD"]
    dsn = f"{host}:{port}/{service}"
    return oracledb.connect(user=user, password=password, dsn=dsn)


def get_snowflake_conn():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "MIGRATION_TEST_DB"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC"),
    )


def ensure_snowflake_context(sf_conn):
    db = os.environ.get("SNOWFLAKE_DATABASE", "MIGRATION_TEST_DB")
    schema = os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC")
    wh = os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
    cur = sf_conn.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
    cur.execute(f"USE DATABASE {db}")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {db}.{schema}")
    cur.execute(f"USE SCHEMA {db}.{schema}")
    cur.execute(f"USE WAREHOUSE {wh}")
    cur.close()


def collect_versions(ora_conn, sf_conn):
    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT banner_full FROM v$version FETCH FIRST 1 ROWS ONLY")
    ora_version = ora_cur.fetchone()[0]
    ora_cur.close()

    sf_cur = sf_conn.cursor()
    sf_cur.execute("SELECT CURRENT_VERSION()")
    sf_version = sf_cur.fetchone()[0]
    sf_cur.execute("SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION")
    tz_row = sf_cur.fetchone()
    sf_timezone = tz_row[1] if tz_row else None
    sf_cur.close()

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "oracledb": oracledb.__version__,
        "snowflake_connector_python": snowflake.connector.__version__,
        "pandas": pd.__version__,
        "pyarrow": pa.__version__,
        "oracle_db": ora_version,
        "snowflake_db": sf_version,
        "snowflake_session_timezone": sf_timezone,
    }


def ora_exec(ora_conn, sql):
    cur = ora_conn.cursor()
    cur.execute(sql)
    cur.close()


def sf_exec(sf_conn, sql):
    cur = sf_conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall() if cur.description else []
    cur.close()
    return rows


def ora_fetch_decimal(ora_conn, sql):
    """Run a query on Oracle returning NUMBER columns as decimal.Decimal (no float64)."""

    def handler(cursor, metadata):
        if metadata.type_code is oracledb.DB_TYPE_NUMBER:
            return cursor.var(decimal.Decimal, arraysize=cursor.arraysize)

    cur = ora_conn.cursor()
    cur.outputtypehandler = handler
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    return rows


def as_decimal(value):
    return decimal.Decimal(str(value)) if value is not None else None


def reset_ora_table(ora_conn, name, ddl):
    cur = ora_conn.cursor()
    cur.execute(
        f"""
        BEGIN
            EXECUTE IMMEDIATE 'DROP TABLE {name} PURGE';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -942 THEN RAISE; END IF;
        END;
        """
    )
    cur.execute(ddl)
    cur.close()


def run_test_1_date_time_loss(ora_conn, sf_conn):
    reset_ora_table(ora_conn, "MIG_T1_DATE", "CREATE TABLE MIG_T1_DATE (id NUMBER, dt DATE)")
    ora_exec(
        ora_conn,
        "INSERT INTO MIG_T1_DATE VALUES (1, TO_DATE('2023-08-14 14:32:07', 'YYYY-MM-DD HH24:MI:SS'))",
    )
    ora_conn.commit()

    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT id, dt, TO_CHAR(dt, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T1_DATE")
    ora_id, ora_dt_py, ora_dt_str = ora_cur.fetchone()
    ora_cur.close()

    # Load into Snowflake DATE column (broken mapping) and TIMESTAMP_NTZ (fix)
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T1_SF_DATE (id NUMBER, dt DATE)")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T1_SF_TS (id NUMBER, dt TIMESTAMP_NTZ)")

    cur = sf_conn.cursor()
    cur.execute("INSERT INTO MIG_T1_SF_DATE (id, dt) VALUES (%s, %s)", (ora_id, ora_dt_py))
    cur.execute("INSERT INTO MIG_T1_SF_TS (id, dt) VALUES (%s, %s)", (ora_id, ora_dt_py))
    cur.close()

    bad_raw = sf_exec(sf_conn, "SELECT id, dt, dt::VARCHAR FROM MIG_T1_SF_DATE")[0]
    bad_formatted = sf_exec(sf_conn, "SELECT id, TO_VARCHAR(dt, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T1_SF_DATE")[0]
    fix_raw = sf_exec(sf_conn, "SELECT id, dt, dt::VARCHAR FROM MIG_T1_SF_TS")[0]
    fix_formatted = sf_exec(sf_conn, "SELECT id, TO_VARCHAR(dt, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T1_SF_TS")[0]

    return {
        "test": "Time lost from DATE",
        "load_path": "parameterized INSERT via cursor.execute (no write_pandas)",
        "oracle_input_str": ora_dt_str,
        "oracle_python_obj": repr(ora_dt_py),
        "snowflake_date_raw_python": repr(bad_raw[1]),
        "snowflake_date_raw_varchar": bad_raw[2],
        "snowflake_date_with_hhmiss_mask": bad_formatted[1],
        "snowflake_timestamp_ntz_raw_python": repr(fix_raw[1]),
        "snowflake_timestamp_ntz_varchar": fix_raw[2],
        "snowflake_timestamp_ntz_fix": fix_formatted[1],
        "time_lost_in_date": bad_formatted[1] != ora_dt_str,
        "preserved_in_timestamp_ntz": fix_formatted[1] == ora_dt_str,
    }


def run_test_2_write_pandas_timestamp(ora_conn, sf_conn):
    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT id, dt FROM MIG_T1_DATE")
    rows = ora_cur.fetchall()
    cols = [d[0] for d in ora_cur.description]
    ora_cur.close()

    df = pd.DataFrame(rows, columns=cols)

    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T2_DEFAULT (ID NUMBER, DT TIMESTAMP_NTZ)")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T2_NO_LOGICAL (ID NUMBER, DT TIMESTAMP_NTZ)")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T2_DEFAULT_UTC (ID NUMBER, DT TIMESTAMP_NTZ)")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T2_WITH_LOGICAL (ID NUMBER, DT TIMESTAMP_NTZ)")

    orig_tz = sf_exec(sf_conn, "SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION")[0][1]

    write_pandas(sf_conn, df, "MIG_T2_DEFAULT")
    write_pandas(sf_conn, df, "MIG_T2_NO_LOGICAL", use_logical_type=False)
    write_pandas(sf_conn, df, "MIG_T2_WITH_LOGICAL", use_logical_type=True)

    sf_exec(sf_conn, "ALTER SESSION SET TIMEZONE = 'UTC'")
    try:
        write_pandas(sf_conn, df, "MIG_T2_DEFAULT_UTC")
        default_utc_res = sf_exec(
            sf_conn, "SELECT ID, TO_VARCHAR(DT, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM MIG_T2_DEFAULT_UTC"
        )[0]
    finally:
        sf_exec(sf_conn, f"ALTER SESSION SET TIMEZONE = '{orig_tz}'")

    default_res = sf_exec(
        sf_conn, "SELECT ID, TO_VARCHAR(DT, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM MIG_T2_DEFAULT"
    )[0]
    no_logical = sf_exec(
        sf_conn, "SELECT ID, TO_VARCHAR(DT, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM MIG_T2_NO_LOGICAL"
    )[0]
    with_logical = sf_exec(
        sf_conn, "SELECT ID, TO_VARCHAR(DT, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM MIG_T2_WITH_LOGICAL"
    )[0]

    return {
        "test": "Timestamp load setting (write_pandas)",
        "load_path": "write_pandas() from a pandas DataFrame",
        "snowflake_default_timezone": orig_tz,
        "pandas_dtypes": {k: str(v) for k, v in df.dtypes.items()},
        "pandas_value": str(df.loc[0, "DT"]),
        "default_omitted_use_logical_type": default_res[1],
        "without_use_logical_type_false": no_logical[1],
        "default_omitted_with_session_utc": default_utc_res[1],
        "with_use_logical_type_true": with_logical[1],
    }


def run_test_3_default_scale(ora_conn, sf_conn):
    reset_ora_table(ora_conn, "MIG_T3_NUM", "CREATE TABLE MIG_T3_NUM (id NUMBER, val NUMBER)")
    ora_exec(ora_conn, "INSERT INTO MIG_T3_NUM VALUES (1, 1234.5678)")
    ora_conn.commit()

    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT id, val, TO_CHAR(val) FROM MIG_T3_NUM")
    ora_id, ora_val, ora_val_str = ora_cur.fetchone()
    ora_cur.close()

    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T3_SF_DEFAULT (id NUMBER, val NUMBER)")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T3_SF_EXPLICIT (id NUMBER, val NUMBER(18, 4))")

    desc_default = sf_exec(sf_conn, "DESCRIBE TABLE MIG_T3_SF_DEFAULT")
    desc_explicit = sf_exec(sf_conn, "DESCRIBE TABLE MIG_T3_SF_EXPLICIT")

    cur = sf_conn.cursor()
    cur.execute("INSERT INTO MIG_T3_SF_DEFAULT (id, val) VALUES (%s, %s)", (ora_id, str(ora_val)))
    cur.execute("INSERT INTO MIG_T3_SF_EXPLICIT (id, val) VALUES (%s, %s)", (ora_id, str(ora_val)))
    cur.close()

    sf_default_val = sf_exec(sf_conn, "SELECT TO_VARCHAR(val) FROM MIG_T3_SF_DEFAULT")[0][0]
    sf_explicit_val = sf_exec(sf_conn, "SELECT TO_VARCHAR(val) FROM MIG_T3_SF_EXPLICIT")[0][0]

    return {
        "test": "Default scale",
        "load_path": "parameterized INSERT via cursor.execute (no write_pandas)",
        "oracle_value": ora_val_str,
        "snowflake_default_number_type": [r[1] for r in desc_default if r[0] == "VAL"][0],
        "snowflake_default_stored": sf_default_val,
        "snowflake_explicit_number_type": [r[1] for r in desc_explicit if r[0] == "VAL"][0],
        "snowflake_explicit_stored": sf_explicit_val,
    }


def run_test_4_python_float_conversion(ora_conn, sf_conn):
    reset_ora_table(ora_conn, "MIG_T4_BIGNUM", "CREATE TABLE MIG_T4_BIGNUM (id NUMBER, val NUMBER(20, 2))")
    ora_exec(ora_conn, "INSERT INTO MIG_T4_BIGNUM VALUES (1, 12345678901234567.89)")
    ora_conn.commit()

    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT TO_CHAR(val, '99999999999999999.99') FROM MIG_T4_BIGNUM")
    ora_exact_str = ora_cur.fetchone()[0].strip()
    ora_cur.close()

    # Path A: default oracledb fetch (float) via pandas
    cur_default = ora_conn.cursor()
    cur_default.execute("SELECT id, val FROM MIG_T4_BIGNUM")
    rows_default = cur_default.fetchall()
    cols_default = [d[0] for d in cur_default.description]
    cur_default.close()
    df_float = pd.DataFrame(rows_default, columns=cols_default)

    # Path B: Decimal fetch via outputtypehandler
    def decimal_output_handler(cursor, metadata):
        if metadata.type_code is oracledb.DB_TYPE_NUMBER:
            return cursor.var(decimal.Decimal, arraysize=cursor.arraysize)

    cur_dec = ora_conn.cursor()
    cur_dec.outputtypehandler = decimal_output_handler
    cur_dec.execute("SELECT id, val FROM MIG_T4_BIGNUM")
    rows_dec = cur_dec.fetchall()
    cur_dec.close()
    dec_val = rows_dec[0][1]

    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T4_SF_FLOAT (ID NUMBER, VAL NUMBER(20, 2))")
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T4_SF_DECIMAL (ID NUMBER, VAL NUMBER(20, 2))")

    write_pandas(sf_conn, df_float, "MIG_T4_SF_FLOAT", use_logical_type=True)

    # Exact string/Decimal load (preserving every digit without IEEE-754 float64)
    cur_sf = sf_conn.cursor()
    cur_sf.execute("INSERT INTO MIG_T4_SF_DECIMAL (ID, VAL) VALUES (%s, %s)", (int(rows_dec[0][0]), str(dec_val)))
    cur_sf.close()

    sf_float_val = sf_exec(sf_conn, "SELECT TO_VARCHAR(VAL) FROM MIG_T4_SF_FLOAT")[0][0]
    sf_decimal_val = sf_exec(sf_conn, "SELECT TO_VARCHAR(VAL) FROM MIG_T4_SF_DECIMAL")[0][0]

    return {
        "test": "Python float conversion",
        "load_path": {
            "float_path": "write_pandas(..., use_logical_type=True) from a float64 DataFrame",
            "decimal_path": "parameterized INSERT of a Decimal-as-string via cursor.execute",
        },
        "oracle_exact": ora_exact_str,
        "python_default_float_repr": repr(rows_default[0][1]),
        "pandas_float64_dtype": str(df_float["VAL"].dtype),
        "snowflake_via_pandas_float": sf_float_val,
        "python_decimal_repr": str(dec_val),
        "snowflake_via_decimal": sf_decimal_val,
    }


def run_test_5_empty_string_and_null(ora_conn, sf_conn):
    reset_ora_table(
        ora_conn,
        "MIG_T5_STR",
        "CREATE TABLE MIG_T5_STR (id NUMBER, a VARCHAR2(20), b VARCHAR2(20))",
    )
    ora_exec(ora_conn, "INSERT INTO MIG_T5_STR VALUES (1, 'abc', NULL)")
    ora_exec(ora_conn, "INSERT INTO MIG_T5_STR VALUES (2, 'abc', '')")
    ora_exec(ora_conn, "INSERT INTO MIG_T5_STR VALUES (3, NULL, 'xyz')")
    ora_exec(ora_conn, "INSERT INTO MIG_T5_STR VALUES (4, NULL, NULL)")
    ora_conn.commit()

    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT id, a, b FROM MIG_T5_STR ORDER BY id")
    extracted_from_oracle = ora_cur.fetchall()
    ora_cur.execute("SELECT id, a || b, CASE WHEN b = '' THEN 1 ELSE 0 END FROM MIG_T5_STR ORDER BY id")
    ora_concat = ora_cur.fetchall()
    ora_cur.execute("SELECT COUNT(*) FROM MIG_T5_STR WHERE b = ''")
    ora_eq_empty_cnt = ora_cur.fetchone()[0]
    ora_cur.execute("SELECT COUNT(*) FROM MIG_T5_STR WHERE b IS NULL")
    ora_is_null_cnt = ora_cur.fetchone()[0]
    ora_cur.close()

    # Load the actual rows extracted from Oracle into Snowflake (no separate literal '')
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T5_SF (id NUMBER, a VARCHAR(20), b VARCHAR(20))")
    sf_cur = sf_conn.cursor()
    sf_cur.executemany(
        "INSERT INTO MIG_T5_SF (id, a, b) VALUES (%s, %s, %s)",
        [(int(r[0]), r[1], r[2]) for r in extracted_from_oracle],
    )
    sf_cur.close()

    sf_concat_raw = sf_exec(
        sf_conn, "SELECT id, a || b, CASE WHEN b = '' THEN 1 ELSE 0 END FROM MIG_T5_SF ORDER BY id"
    )
    sf_eq_empty_cnt = sf_exec(sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF WHERE b = ''")[0][0]
    sf_is_null_cnt = sf_exec(sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF WHERE b IS NULL")[0][0]

    # COALESCE-only rewrite: wrong when both operands are NULL (returns '' where Oracle returns NULL)
    sf_concat_coalesce_only = sf_exec(
        sf_conn,
        "SELECT id, COALESCE(a, '') || COALESCE(b, '') FROM MIG_T5_SF ORDER BY id",
    )
    # Fix: mimic Oracle concat & empty/null handling explicitly
    sf_concat_fix = sf_exec(
        sf_conn,
        "SELECT id, NULLIF(COALESCE(a, '') || COALESCE(b, ''), '') FROM MIG_T5_SF ORDER BY id",
    )
    sf_null_or_empty_cnt = sf_exec(sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF WHERE NULLIF(b, '') IS NULL")[0][0]

    # Separate check: data that really contains a literal '' (e.g. JSON/EMPTY_FIELD_AS_NULL=FALSE load).
    # Same four logical rows as Oracle, but row 2 carries a real '' instead of NULL.
    sf_exec(sf_conn, "CREATE OR REPLACE TABLE MIG_T5_SF_NATIVE_EMPTY (id NUMBER, a VARCHAR(20), b VARCHAR(20))")
    sf_exec(
        sf_conn,
        "INSERT INTO MIG_T5_SF_NATIVE_EMPTY VALUES (1, 'abc', NULL), (2, 'abc', ''), (3, NULL, 'xyz'), (4, NULL, NULL)",
    )
    sf_native_eq_empty_cnt = sf_exec(sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF_NATIVE_EMPTY WHERE b = ''")[0][0]
    sf_native_is_null_cnt = sf_exec(sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF_NATIVE_EMPTY WHERE b IS NULL")[0][0]
    sf_native_nullif_cnt = sf_exec(
        sf_conn, "SELECT COUNT(*) FROM MIG_T5_SF_NATIVE_EMPTY WHERE NULLIF(b, '') IS NULL"
    )[0][0]
    sf_native_concat_raw = sf_exec(sf_conn, "SELECT id, a || b FROM MIG_T5_SF_NATIVE_EMPTY ORDER BY id")
    sf_native_concat_fix = sf_exec(
        sf_conn,
        "SELECT id, NULLIF(COALESCE(a, '') || COALESCE(b, ''), '') FROM MIG_T5_SF_NATIVE_EMPTY ORDER BY id",
    )

    return {
        "test": "Empty string and NULL",
        "load_path": "parameterized INSERT via cursor.executemany (no write_pandas)",
        "extracted_from_oracle_rows": extracted_from_oracle,
        "oracle_concat_rows": ora_concat,
        "oracle_where_eq_empty_count": ora_eq_empty_cnt,
        "oracle_where_is_null_count": ora_is_null_cnt,
        "snowflake_migrated_concat_rows": sf_concat_raw,
        "snowflake_migrated_where_eq_empty_count": sf_eq_empty_cnt,
        "snowflake_migrated_where_is_null_count": sf_is_null_cnt,
        "snowflake_coalesce_only_concat_rows": sf_concat_coalesce_only,
        "snowflake_fixed_concat_rows": sf_concat_fix,
        "snowflake_fixed_nullif_is_null_count": sf_null_or_empty_cnt,
        "snowflake_native_empty_where_eq_empty_count": sf_native_eq_empty_cnt,
        "snowflake_native_empty_where_is_null_count": sf_native_is_null_cnt,
        "snowflake_native_empty_nullif_is_null_count": sf_native_nullif_cnt,
        "snowflake_native_empty_concat_rows": sf_native_concat_raw,
        "snowflake_native_empty_fixed_concat_rows": sf_native_concat_fix,
    }


def run_test_6_weak_validation(ora_conn, sf_conn):
    checks = {}

    # 1. Row-count checks across failed cases
    for label, ora_tbl, sf_tbl in [
        ("date_time_loss", "MIG_T1_DATE", "MIG_T1_SF_DATE"),
        ("write_pandas_timestamp", "MIG_T1_DATE", "MIG_T2_DEFAULT"),
        ("default_scale", "MIG_T3_NUM", "MIG_T3_SF_DEFAULT"),
        ("float_precision", "MIG_T4_BIGNUM", "MIG_T4_SF_FLOAT"),
        ("empty_vs_null", "MIG_T5_STR", "MIG_T5_SF"),
    ]:
        ora_cur = ora_conn.cursor()
        ora_cur.execute(f"SELECT COUNT(*) FROM {ora_tbl}")
        ora_cnt = ora_cur.fetchone()[0]
        ora_cur.close()
        sf_cnt = sf_exec(sf_conn, f"SELECT COUNT(*) FROM {sf_tbl}")[0][0]
        checks[label] = {
            "oracle_row_count": ora_cnt,
            "snowflake_row_count": sf_cnt,
            "row_count_passed": ora_cnt == sf_cnt,
        }

    # 2. Value-level checks that catch each corruption
    # DATE vs TIMESTAMP_NTZ value check
    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT TO_CHAR(dt, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T1_DATE WHERE id = 1")
    ora_dt = ora_cur.fetchone()[0]
    ora_cur.close()
    sf_dt = sf_exec(sf_conn, "SELECT TO_VARCHAR(dt, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T1_SF_DATE WHERE id = 1")[0][0]
    checks["date_time_loss"]["value_check_oracle"] = ora_dt
    checks["date_time_loss"]["value_check_snowflake"] = sf_dt
    checks["date_time_loss"]["value_check_passed"] = ora_dt == sf_dt

    # write_pandas timestamp value check
    sf_wp_ts = sf_exec(
        sf_conn, "SELECT TO_VARCHAR(DT, 'YYYY-MM-DD HH24:MI:SS') FROM MIG_T2_DEFAULT WHERE ID = 1"
    )[0][0]
    checks["write_pandas_timestamp"]["value_check_oracle"] = ora_dt
    checks["write_pandas_timestamp"]["value_check_snowflake"] = sf_wp_ts
    checks["write_pandas_timestamp"]["value_check_passed"] = ora_dt == sf_wp_ts

    # Numeric checks compare exact Decimals, not strings (default string formatting differs,
    # e.g. Oracle TO_CHAR(0.5) is '.5' but Snowflake TO_VARCHAR(0.5) is '0.5').
    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT TO_CHAR(0.5) FROM dual")
    ora_half_str = ora_cur.fetchone()[0]
    ora_cur.close()
    sf_half_str = sf_exec(sf_conn, "SELECT TO_VARCHAR(0.5)")[0][0]
    checks["format_mask_demo"] = {
        "oracle_to_char_0_5": ora_half_str,
        "snowflake_to_varchar_0_5": sf_half_str,
        "strings_equal": ora_half_str == sf_half_str,
        "decimals_equal": as_decimal(ora_half_str) == as_decimal(sf_half_str),
    }

    # Default scale value check (SUM compared as Decimal)
    ora_sum = ora_fetch_decimal(ora_conn, "SELECT SUM(val) FROM MIG_T3_NUM")[0][0]
    sf_sum = as_decimal(sf_exec(sf_conn, "SELECT SUM(val) FROM MIG_T3_SF_DEFAULT")[0][0])
    sf_sum_fixed = as_decimal(sf_exec(sf_conn, "SELECT SUM(val) FROM MIG_T3_SF_EXPLICIT")[0][0])
    checks["default_scale"]["value_check_oracle_sum"] = str(ora_sum)
    checks["default_scale"]["value_check_snowflake_sum"] = str(sf_sum)
    checks["default_scale"]["value_check_passed"] = ora_sum == sf_sum
    checks["default_scale"]["fixed_snowflake_sum"] = str(sf_sum_fixed)
    checks["default_scale"]["fixed_value_check_passed"] = ora_sum == sf_sum_fixed

    # Float precision value check (exact Decimal comparison)
    ora_big = ora_fetch_decimal(ora_conn, "SELECT val FROM MIG_T4_BIGNUM WHERE id = 1")[0][0]
    sf_big = as_decimal(sf_exec(sf_conn, "SELECT VAL FROM MIG_T4_SF_FLOAT WHERE ID = 1")[0][0])
    sf_big_fixed = as_decimal(sf_exec(sf_conn, "SELECT VAL FROM MIG_T4_SF_DECIMAL WHERE ID = 1")[0][0])
    checks["float_precision"]["value_check_oracle"] = str(ora_big)
    checks["float_precision"]["value_check_snowflake"] = str(sf_big)
    checks["float_precision"]["value_check_passed"] = ora_big == sf_big
    checks["float_precision"]["fixed_snowflake_value"] = str(sf_big_fixed)
    checks["float_precision"]["fixed_value_check_passed"] = ora_big == sf_big_fixed

    # Empty string & NULL concatenated output + cross-DB SHA-256 check.
    # Both sides hash the canonical string  <id>|<concat, or '<NULL>' when the concat is NULL>.
    ora_hash_sql = (
        "SELECT RAWTOHEX(STANDARD_HASH(id || '|' || NVL(a || b, '<NULL>'), 'SHA256')) "
        "FROM MIG_T5_STR ORDER BY id"
    )
    sf_raw_hash_sql = (
        "SELECT UPPER(SHA2(id || '|' || COALESCE(a || b, '<NULL>'), 256)) FROM MIG_T5_SF ORDER BY id"
    )
    sf_fixed_hash_sql = (
        "SELECT UPPER(SHA2(id || '|' || COALESCE(NULLIF(COALESCE(a, '') || COALESCE(b, ''), ''), '<NULL>'), 256)) "
        "FROM MIG_T5_SF ORDER BY id"
    )
    ora_cur = ora_conn.cursor()
    ora_cur.execute("SELECT id, a || b FROM MIG_T5_STR ORDER BY id")
    ora_c = ora_cur.fetchall()
    ora_cur.execute(ora_hash_sql)
    ora_hashes = [r[0] for r in ora_cur.fetchall()]
    ora_cur.close()
    sf_c = sf_exec(sf_conn, "SELECT id, a || b FROM MIG_T5_SF ORDER BY id")
    sf_c_fixed = sf_exec(
        sf_conn, "SELECT id, NULLIF(COALESCE(a, '') || COALESCE(b, ''), '') FROM MIG_T5_SF ORDER BY id"
    )
    sf_hashes = [r[0] for r in sf_exec(sf_conn, sf_raw_hash_sql)]
    sf_hashes_fixed = [r[0] for r in sf_exec(sf_conn, sf_fixed_hash_sql)]
    checks["empty_vs_null"]["value_check_oracle_concat"] = ora_c
    checks["empty_vs_null"]["value_check_snowflake_concat"] = sf_c
    checks["empty_vs_null"]["value_check_passed"] = ora_c == sf_c
    checks["empty_vs_null"]["sha256_oracle_expression"] = ora_hash_sql
    checks["empty_vs_null"]["sha256_snowflake_expression"] = sf_raw_hash_sql
    checks["empty_vs_null"]["sha256_oracle"] = ora_hashes
    checks["empty_vs_null"]["sha256_snowflake"] = sf_hashes
    checks["empty_vs_null"]["sha256_passed"] = ora_hashes == sf_hashes
    checks["empty_vs_null"]["fixed_concat"] = sf_c_fixed
    checks["empty_vs_null"]["fixed_value_check_passed"] = ora_c == sf_c_fixed
    checks["empty_vs_null"]["sha256_snowflake_fixed_expression"] = sf_fixed_hash_sql
    checks["empty_vs_null"]["sha256_snowflake_fixed"] = sf_hashes_fixed
    checks["empty_vs_null"]["fixed_sha256_passed"] = ora_hashes == sf_hashes_fixed

    return {"test": "Weak validation", "checks": checks}


class _WarningLogHandler(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.WARNING)
        self.records = []

    def emit(self, record):
        self.records.append(f"{record.name} {record.levelname}: {record.getMessage()}")


def run_captured(fn, *args):
    """Run one test and record every Python warning and WARNING+ log line it emitted."""
    handler = _WarningLogHandler()
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = fn(*args)
    finally:
        root.removeHandler(handler)
    result["python_warnings"] = [f"{w.category.__name__}: {w.message}" for w in caught]
    result["log_warnings"] = handler.records
    return result


def main():
    load_dotenv(ROOT / ".env")
    required = [
        "ORACLE_HOST",
        "ORACLE_SERVICE",
        "ORACLE_USER",
        "ORACLE_PASSWORD",
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"Missing required environment variables in .env: {', '.join(missing)}")

    ora_conn = get_oracle_conn()
    sf_conn = get_snowflake_conn()
    try:
        ensure_snowflake_context(sf_conn)
        results = {
            "versions": collect_versions(ora_conn, sf_conn),
            "tests": [
                run_captured(run_test_1_date_time_loss, ora_conn, sf_conn),
                run_captured(run_test_2_write_pandas_timestamp, ora_conn, sf_conn),
                run_captured(run_test_3_default_scale, ora_conn, sf_conn),
                run_captured(run_test_4_python_float_conversion, ora_conn, sf_conn),
                run_captured(run_test_5_empty_string_and_null, ora_conn, sf_conn),
                run_captured(run_test_6_weak_validation, ora_conn, sf_conn),
            ],
        }
    finally:
        ora_conn.close()
        sf_conn.close()

    out_json = RESULTS_DIR / "latest_run.json"
    out_json.write_text(json.dumps(results, indent=2, default=str))
    print(json.dumps(results, indent=2, default=str))
    print(f"\nSaved results to {out_json}")


if __name__ == "__main__":
    main()
