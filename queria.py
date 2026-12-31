"""Fetch Queria's processed EDINET tables for private research."""
import argparse
import json
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from common import canonical, digest, now

API = "https://api.queria.io/v1/datasets/queria/edinet"
CATALOG_BASE = "https://data.queria.io/datasets/queria/edinet/"
VERSION = r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"
START = date(2016, 11, 14)
# Keep the v1 Parquet columns and order independent of Queria's public schema.
TABLES = {
    "business_results": """
        t.document_id AS doc_id, t.edinet_code, t.securities_code AS sec_code,
        t.legal_entity_number AS corporate_number, t.filer_name, t.period_end,
        t.year_offset, t.fiscal_year, t.net_sales, t.ordinary_income, t.profit_before_tax,
        t.net_income, t.profit_attributable_to_owners, t.comprehensive_income,
        t.net_assets, t.total_assets, t.capital_stock, t.total_issued_shares,
        t.net_assets_per_share, t.basic_eps, t.diluted_eps, t.equity_to_asset_ratio,
        t.roe, t.per, t.dividend_per_share, t.interim_dividend_per_share, t.payout_ratio,
        t.cash_and_equivalents, t.operating_cash_flow, t.investing_cash_flow, t.financing_cash_flow
    """,
    "company_profiles": """
        t.document_id AS doc_id, t.consolidated_subsidiaries, t.research_and_development_expenses
    """,
    "human_capital": """
        t.document_id AS doc_id, t.edinet_code, t.securities_code AS sec_code,
        t.legal_entity_number AS corporate_number, t.filer_name, t.period_end,
        t.fiscal_year, t.submit_date, t.number_of_employees_consolidated, t.number_of_employees,
        t.temporary_workers_consolidated, t.temporary_workers, t.average_age,
        t.average_length_of_service, t.average_annual_salary, t.female_manager_ratio,
        t.female_to_male_wage_ratio, t.female_to_male_wage_ratio_regular,
        t.female_to_male_wage_ratio_non_regular, t.male_childcare_leave_rate,
        t.male_childcare_leave_rate_basis, t.female_officers, t.female_officer_ratio
    """,
}


def catalog_metadata():
    request = Request(API, headers={"User-Agent": "edinet-fetch (+https://github.com/seikoubon/edinet-fetch)", "Accept": "application/json"})
    with urlopen(request, timeout=30) as response:
        meta = json.load(response)
    validate_catalog(meta)
    return meta


def validate_catalog(meta):
    # Pin the check and all table reads to one public EDINET release.
    url = meta.get("versioned_catalog_url")
    if meta.get("visibility") == "public" and isinstance(url, str):
        if re.fullmatch(re.escape(CATALOG_BASE + "rest/") + VERSION, url):
            return "iceberg"
        if re.fullmatch(re.escape(CATALOG_BASE + "metadata.db?v=") + VERSION, url):
            return "ducklake"
    raise ValueError("Unexpected Queria catalog")


def check(root):
    from storage import Storage

    meta = catalog_metadata()
    version = digest(meta["versioned_catalog_url"].encode())[:24]
    store = Storage(root, prefix="japan-swing/queria/bulk/v1")
    pages = store.s3.get_paginator("list_objects_v2").paginate(
        Bucket=store.bucket, Prefix=store.key(f"{START}_")
    )
    published = any(
        entry["Key"].endswith(f"/{version}/manifest.json")
        for page in pages for entry in page.get("Contents", [])
    )
    if not published:
        (root / "release.json").write_bytes(canonical(meta))
    print(f"Queria release {version}: {'already published' if published else 'new'}")
    if "GITHUB_OUTPUT" in os.environ:
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
            print(f"new_release={str(not published).lower()}", file=out)


def extract(root, end, meta=None):
    import duckdb

    meta = catalog_metadata() if meta is None else meta
    backend = validate_catalog(meta)
    url = meta["versioned_catalog_url"]
    observed = now()
    root.mkdir(parents=True, exist_ok=True)
    files = {}
    with duckdb.connect(config={"threads": 1, "memory_limit": "2GB"}) as db:
        db.execute("INSTALL httpfs; LOAD httpfs")
        db.execute(f"INSTALL {backend}; LOAD {backend}")
        db.execute("SET http_timeout=60; SET http_retries=1")
        if backend == "iceberg":
            db.execute(f"ATTACH '' AS edinet (TYPE iceberg, ENDPOINT '{url}', "
                       "AUTHORIZATION_TYPE 'none', READ_ONLY)")
        else:
            db.execute(f"ATTACH 'ducklake:{url}' AS edinet (READ_ONLY)")
        db.execute("""
            CREATE TEMP TABLE selected_docs AS
            SELECT document_id AS doc_id, sequence_number AS seq_number, edinet_code,
                   securities_code AS sec_code, legal_entity_number AS corporate_number,
                   filer_name, fund_code, ordinance_code, form_code,
                   document_type_code AS doc_type_code, document_type_name AS doc_type_name,
                   period_start, period_end, submitted_at AS submit_datetime, submit_date,
                   document_description AS doc_description, issuer_edinet_code, subject_edinet_code,
                   subsidiary_edinet_code, current_report_reason, parent_document_id AS parent_doc_id,
                   operated_at AS ope_datetime, withdrawal_status, is_withdrawn,
                   document_info_edit_status AS doc_info_edit_status, disclosure_status,
                   has_xbrl, has_pdf, has_attachment_document AS has_attach_doc,
                   has_english_document AS has_english_doc, has_csv, legal_status
            FROM edinet.filings.documents
            WHERE submit_date BETWEEN ? AND ? AND ordinance_code = '010'
              AND document_type_code IN ('120','130','140','150','160','170')
              AND nullif(trim(securities_code),'') IS NOT NULL
        """, [START, end])
        # Several source listings can refer to the same filing. Preserve all of
        # them, but join each financial observation to the filing only once.
        db.execute("""
            CREATE TEMP TABLE filing_keys AS
            SELECT doc_id,
                   CASE WHEN count(DISTINCT submit_datetime) = 1 THEN min(submit_datetime) END AS submit_datetime,
                   CASE WHEN count(DISTINCT sec_code) = 1 THEN min(sec_code) END AS sec_code,
                   CASE WHEN count(DISTINCT doc_type_code) = 1 THEN min(doc_type_code) END AS doc_type_code
            FROM selected_docs WHERE doc_id IS NOT NULL GROUP BY doc_id
        """)
        queries = {"documents": "FROM selected_docs"}
        for table, columns in TABLES.items():
            queries[table] = f"""
                SELECT {columns}, d.submit_datetime AS filing_submitted_at,
                       d.sec_code AS filing_sec_code, d.doc_type_code AS filing_type
                FROM edinet.filings.{table} AS t
                JOIN filing_keys AS d ON t.document_id = d.doc_id
            """
        seen, unique = db.execute("SELECT count(*), count(DISTINCT doc_id) FROM selected_docs").fetchall()[0]
        print(f"Filing index: {seen} rows, {unique} distinct filings", flush=True)
        if not unique:
            raise ValueError("No filings in the selected interval")
        for name, sql in queries.items():
            path = root / (name + ".parquet")
            db.sql(sql).write_parquet(str(path), compression="zstd")
            count, docs = db.execute("SELECT count(*), count(DISTINCT doc_id) FROM read_parquet(?)", [str(path)]).fetchall()[0]
            if not count:
                raise ValueError(f"No rows for {name}")
            files[path.name] = {"rows": count, "documents": docs, "bytes": path.stat().st_size, "sha256": digest(path.read_bytes())}
            print(f"{name}: {count} rows, {docs} filings", flush=True)
        first, last, companies = db.execute("SELECT min(submit_date), max(submit_date), count(DISTINCT sec_code) FROM selected_docs").fetchall()[0]
    manifest = {
        "origin": "金融庁 EDINET", "processor": "Queria", "dataset": "https://queria.io/datasets/queria/edinet",
        "catalog": url, "updated_at": meta["updated_at"], "observed_at": observed,
        "start": str(START), "end": str(end), "first_filing": str(first), "last_filing": str(last),
        "securities": companies, "files": files, "backtest_approved": False,
    }
    (root / "manifest.json").write_bytes(canonical(manifest))


def publish(root):
    from botocore.exceptions import ClientError
    from storage import Storage

    manifest = json.loads((root / "manifest.json").read_bytes())
    store = Storage(root, prefix="japan-swing/queria/bulk/v1")
    version = digest(manifest["catalog"].encode())[:24]
    snapshot = f"{manifest['start']}_{manifest['end']}/{version}"
    key = store.key(snapshot + "/manifest.json")
    try:
        prior = json.loads(store.s3.get_object(Bucket=store.bucket, Key=key)["Body"].read())
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
    else:
        if prior["catalog"] != manifest["catalog"]:
            raise ValueError("Catalog mismatch in existing snapshot")
        print(f"Already published: {snapshot}")
        return

    for filename, info in manifest["files"].items():
        object_key = store.key(snapshot + "/" + filename)
        body = (root / filename).read_bytes()
        if digest(body) != info["sha256"]:
            raise ValueError(f"Local checksum mismatch: {filename}")
        store.s3.put_object(Bucket=store.bucket, Key=object_key, Body=body, Metadata={"sha256": info["sha256"]})
        stored = store.s3.head_object(Bucket=store.bucket, Key=object_key)
        if stored["ContentLength"] != info["bytes"] or stored["Metadata"].get("sha256") != info["sha256"]:
            raise ValueError(f"R2 upload mismatch: {filename}")
    store.s3.put_object(Bucket=store.bucket, Key=key, Body=canonical(manifest), ContentType="application/json")
    print(f"R2 published: {snapshot}, {manifest['securities']} security codes, "
          f"{manifest['first_filing']} to {manifest['last_filing']}, "
          f"{sum(f['bytes'] for f in manifest['files'].values())} Parquet bytes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=["check", "extract", "publish"])
    parser.add_argument("directory", type=Path)
    parser.add_argument("--release", type=Path)
    args = parser.parse_args()
    if args.operation == "check":
        check(args.directory)
    elif args.operation == "extract":
        today = datetime.now(ZoneInfo("Asia/Tokyo")).date()
        if args.release:
            extract(args.directory, today, json.loads(args.release.read_bytes()))
        else:
            extract(args.directory, today - timedelta(days=1))
    else:
        publish(args.directory)
