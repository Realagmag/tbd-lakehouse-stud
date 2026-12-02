import marimo

app = marimo.App(width="medium")


@app.cell
def _():
    import hashlib
    import re
    from datetime import date, datetime

    import marimo as mo
    import pandas as pd

    from tbd_lakehouse.lab import engines
    from tbd_lakehouse.lab.engines import duckdb_df, snowflake_df_as, spark_df

    engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"

    mo.md(
        """
        # Task 2: `MARKETING` role and masking (team 10)

        Verification of `MARKETING` / `MARKETING_USER` on `SILVER.CUSTOMERS_CURRENT` (batch)
        and `SILVER.ORDERS_LATEST` (streaming) in Snowflake and Spark (Horizon Scan Plan).
        """
    )
    return date, datetime, duckdb_df, engines, hashlib, mo, pd, re, snowflake_df_as, spark_df


@app.cell
def _(date, datetime, hashlib, pd, re):
    def _to_date(v):
        if pd.isna(v):
            return None
        if isinstance(v, (pd.Timestamp, datetime)):
            return v.date()
        return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])

    def mask_name(v):
        return None if pd.isna(v) else re.sub(r"(.).", r"\1*", str(v))

    def mask_email(v):
        if pd.isna(v):
            return None
        local, _, domain = str(v).partition("@")
        return f"{hashlib.sha256(local.lower().encode()).hexdigest()[:8]}@{domain}"

    def mask_phone(v):
        if pd.isna(v):
            return None
        s = str(v)
        return s[:3] + "***" if s.startswith("+") else "***"

    def mask_address(v):
        return None if pd.isna(v) else hashlib.sha256(str(v).lower().encode()).hexdigest()[:12]

    def mask_dob(v):
        d = _to_date(v)
        return None if d is None else date((d.year // 10) * 10, 1, 1)

    def mask_ip(v):
        if pd.isna(v):
            return None
        parts = str(v).split(".")
        return f"{parts[0]}.{parts[1] if len(parts) > 1 else ''}.0.0"

    def mask_card(v):
        return None if pd.isna(v) else "*" * len(str(v))

    MASK_FNS = {
        "NAME": mask_name,
        "EMAIL": mask_email,
        "PHONE": mask_phone,
        "ADDRESS": mask_address,
        "DOB": mask_dob,
        "IP": mask_ip,
        "CARD": mask_card,
    }

    def check_columns(raw_sf, raw_sp, mkt_sf, mkt_sp, pii_cols: dict[str, str]) -> pd.DataFrame:
        rows = []
        for col, pii_type in pii_cols.items():
            fn = MASK_FNS[pii_type]
            exp_sf = [fn(v) for v in raw_sf[col]]
            exp_sp = [fn(v) for v in raw_sp[col]]
            norm = _to_date if pii_type == "DOB" else (lambda v: None if pd.isna(v) else v)
            sf_ok = bool(exp_sf) and [norm(v) for v in mkt_sf[col]] == exp_sf
            sp_ok = bool(exp_sp) and [norm(v) for v in mkt_sp[col]] == exp_sp
            rows.append(
                {
                    "column": col,
                    "pii_type": pii_type,
                    "raw_sample": None if pd.isna(raw_sf[col].iloc[0]) else str(raw_sf[col].iloc[0]),
                    "expected": None if pd.isna(exp_sf[0]) else str(exp_sf[0]),
                    "sf": "PASS" if sf_ok else "FAIL",
                    "spark": "PASS" if sp_ok else "FAIL",
                    "result": "PASS" if (sf_ok and sp_ok) else "FAIL",
                }
            )
        return pd.DataFrame(rows)

    return MASK_FNS, check_columns


@app.cell
def _(check_columns, mo, snowflake_df_as, spark_df):
    _cols = "customer_id, first_name, last_name, email, phone, date_of_birth, street, postal_code, country"
    _raw_sf = snowflake_df_as(
        f"SELECT {_cols} FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT ORDER BY customer_id LIMIT 10",
        "PII_ADMIN_USER",
    ).rename(columns=str.lower)
    _ids = ", ".join(f"'{i}'" for i in _raw_sf["customer_id"])
    _sql = f"SELECT {_cols} FROM {{db}}.SILVER.CUSTOMERS_CURRENT WHERE customer_id IN ({_ids}) ORDER BY customer_id"
    _raw_sp = spark_df(_sql, "PII_ADMIN_USER").rename(columns=str.lower)
    _mkt_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "MARKETING_USER").rename(columns=str.lower)
    _mkt_sp = spark_df(_sql, "MARKETING_USER").rename(columns=str.lower)

    _res = check_columns(
        _raw_sf,
        _raw_sp,
        _mkt_sf,
        _mkt_sp,
        {
            "first_name": "NAME",
            "last_name": "NAME",
            "email": "EMAIL",
            "phone": "PHONE",
            "date_of_birth": "DOB",
            "street": "ADDRESS",
            "postal_code": "ADDRESS",
        },
    )

    mo.vstack(
        [
            mo.md("## 1. `SILVER.CUSTOMERS_CURRENT` (batch)"),
            _res,
            mo.md("**Raw (`PII_ADMIN_USER`, Snowflake)**"),
            _raw_sf.head(5),
            mo.md("**Masked (`MARKETING_USER`, Snowflake)**"),
            _mkt_sf.head(5),
            mo.md("**Masked (`MARKETING_USER`, Spark via Horizon)**"),
            _mkt_sp.head(5),
        ]
    )
    return


@app.cell
def _(check_columns, mo, snowflake_df_as, spark_df):
    _cols = "order_id, card_last4, ip_address, shipping_street, shipping_postal_code"
    _raw_sf = snowflake_df_as(
        f"SELECT {_cols} FROM LAKEHOUSE.SILVER.ORDERS_LATEST ORDER BY order_id LIMIT 10",
        "PII_ADMIN_USER",
    ).rename(columns=str.lower)
    _ids = ", ".join(f"'{i}'" for i in _raw_sf["order_id"])
    _sql = f"SELECT {_cols} FROM {{db}}.SILVER.ORDERS_LATEST WHERE order_id IN ({_ids}) ORDER BY order_id"
    _raw_sp = spark_df(_sql, "PII_ADMIN_USER").rename(columns=str.lower)
    _mkt_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "MARKETING_USER").rename(columns=str.lower)
    _mkt_sp = spark_df(_sql, "MARKETING_USER").rename(columns=str.lower)

    _res = check_columns(
        _raw_sf,
        _raw_sp,
        _mkt_sf,
        _mkt_sp,
        {
            "card_last4": "CARD",
            "ip_address": "IP",
            "shipping_street": "ADDRESS",
            "shipping_postal_code": "ADDRESS",
        },
    )

    mo.vstack(
        [
            mo.md("## 2. `SILVER.ORDERS_LATEST` (streaming)"),
            _res,
            mo.md("**Raw (`PII_ADMIN_USER`, Snowflake)**"),
            _raw_sf.head(5),
            mo.md("**Masked (`MARKETING_USER`, Snowflake)**"),
            _mkt_sf.head(5),
            mo.md("**Masked (`MARKETING_USER`, Spark via Horizon)**"),
            _mkt_sp.head(5),
        ]
    )
    return


@app.cell
def _(mo, snowflake_df_as):
    _sql = (
        "SELECT country, COUNT(*) AS row_count "
        "FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT GROUP BY country ORDER BY country"
    )
    _admin = snowflake_df_as(_sql, "PII_ADMIN_USER").rename(columns=str.lower).rename(columns={"row_count": "PII_ADMIN_USER"})
    _mkt = snowflake_df_as(_sql, "MARKETING_USER").rename(columns=str.lower).rename(columns={"row_count": "MARKETING_USER"})
    _sup = snowflake_df_as(_sql, "SUPPORT_USER").rename(columns=str.lower).rename(columns={"row_count": "SUPPORT_USER"})
    _merged = _admin.merge(_mkt, on="country", how="outer").merge(_sup, on="country", how="outer").fillna(0)
    for _c in ("PII_ADMIN_USER", "MARKETING_USER", "SUPPORT_USER"):
        _merged[_c] = _merged[_c].astype(int)

    mo.vstack(
        [
            mo.md(
                """
                ## 3. Row access policy on `SILVER.CUSTOMERS_CURRENT`

                `MARKETING` was added to `all_rows_roles` in `LAKEHOUSE.GOVERNANCE.RAP_SUPPORT_COUNTRY`
                (`CURRENT_ROLE() IN ('PII_ADMIN', 'PIPELINE_ADMIN', 'ANALYST', 'ACCOUNTADMIN', 'MARKETING')`),
                so `MARKETING_USER` sees **all countries and all rows** (matching `PII_ADMIN_USER`) for
                customer segmentation, while `SUPPORT_USER` remains restricted to `PL` and `NL` via
                `GOVERNANCE.SUPPORT_COUNTRY_MAP`.
                """
            ),
            _merged,
        ]
    )
    return


@app.cell
def _(duckdb_df, mo, pd, snowflake_df_as, spark_df):
    _duck_rows = []
    for _tbl in ("SILVER.CUSTOMERS_CURRENT", "SILVER.ORDERS_LATEST"):
        try:
            duckdb_df(f"SELECT * FROM {{db}}.{_tbl} LIMIT 1", "MARKETING_USER")
            _duck_rows.append({"table": _tbl, "status": "FAIL", "error": "Unexpectedly allowed"})
        except Exception as _e:
            _duck_rows.append({"table": _tbl, "status": "PASS", "error": str(_e)[:220]})

    _sup_cust = spark_df(
        "SELECT customer_id, first_name, email, phone, date_of_birth, street, country "
        "FROM {db}.SILVER.CUSTOMERS_CURRENT ORDER BY customer_id LIMIT 5",
        "SUPPORT_USER",
    ).rename(columns=str.lower)
    _sup_ord = snowflake_df_as(
        "SELECT order_id, card_last4, ip_address, shipping_street "
        "FROM LAKEHOUSE.SILVER.ORDERS_LATEST ORDER BY order_id LIMIT 5",
        "SUPPORT_USER",
    ).rename(columns=str.lower)

    mo.vstack(
        [
            mo.md("## 4. DuckDB refused & `SUPPORT_USER` unchanged"),
            mo.md("**DuckDB (as `MARKETING_USER`)**"),
            pd.DataFrame(_duck_rows),
            mo.md("**`SUPPORT_USER` — `SILVER.CUSTOMERS_CURRENT` (Spark: only `PL`/`NL` and original masking)**"),
            _sup_cust,
            mo.md("**`SUPPORT_USER` — `SILVER.ORDERS_LATEST` (Snowflake: original masking)**"),
            _sup_ord,
        ]
    )
    return


if __name__ == "__main__":
    app.run()
