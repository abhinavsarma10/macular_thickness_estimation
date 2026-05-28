"""
pipeline.py
===========
ETL: JSON patient data → PostgreSQL (SQLAlchemy + pandas)

Fixes applied to the original script
--------------------------------------
1. JSONB cast        — raw_data was written as plain TEXT. Fixed: dtype={"raw_data": JSONB}.
2. Duplicate reports — 679 report IDs appear in both files. Fixed: dedup keeping is_postop=True.
3. Sparse fields     — lens_name/surgery_eye only exist on surgery_summary rows.
4. Patient dedup     — 102 UHIDs shared across files. Fixed: postop row (richer) wins.
5. SSL               — sslmode=disable required inside docker-compose.
6. numpy.bool_ bug   — pandas bool columns serialise as Postgres arrays "{}". 
                       Fixed: cast is_postop to Python bool via .astype(object) + map(bool).
"""

import json
import os
import sys

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, Boolean
from sqlalchemy.dialects.postgresql import JSONB

load_dotenv()

# ── Connection ────────────────────────────────────────────────────────────────

def get_engine():
    user = os.getenv("POSTGRES_USER")
    pw   = os.getenv("POSTGRES_PASSWORD")
    db   = os.getenv("POSTGRES_DB")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    ssl  = os.getenv("DB_SSLMODE", "disable")
    url  = f"postgresql+psycopg2://{user}:{pw}@{host}:{port}/{db}?sslmode={ssl}"
    return create_engine(url, future=True)

# ── Data loading ──────────────────────────────────────────────────────────────

FILES = [
    ("data/all_patients_encoded_sanitized.json",   False),
    ("data/postop_patients_encoded_sanitized.json", True),
]

def load_raw():
    patient_rows = []
    report_rows  = []

    for file_path, is_postop_file in FILES:
        print(f"  Reading {file_path} …")
        try:
            with open(file_path) as f:
                data = json.load(f)
        except FileNotFoundError:
            print(f"  ⚠  {file_path} not found — skipping.")
            continue

        for p in data:
            uhid = p.get("uhid")

            patient_rows.append({
                "uhid":                      uhid,
                "name":                      p.get("name"),
                "contact_number":            p.get("contactNumber"),
                "created_at":                p.get("createdAt"),
                "updated_at":                p.get("updatedAt"),
                "report_types":              p.get("reportTypes", []),
                "has_pre_op_questionnaire":  p.get("hasPreOpQuestionnaire", False),
                "has_post_op_questionnaire": p.get("hasPostOpQuestionnaire", False),
                "postop_submitted_date":     p.get("postOpSubmittedDate"),
                "_from_postop_file":         is_postop_file,
            })

            for r in p.get("reports", []):
                m  = r.get("measurements") or {}
                rt = r.get("reportType")

                # lens_name / surgery_eye only exist on surgery_summary reports
                lens_name   = m.get("selectedLensName") if rt == "surgery_summary" else None
                surgery_eye = m.get("surgeryEye")        if rt == "surgery_summary" else None

                report_rows.append({
                    "report_id":   r.get("id"),
                    "uhid":        uhid,
                    "report_type": rt,
                    "is_postop":   is_postop_file,   # numpy.bool_ — fixed below
                    "lens_name":   lens_name,
                    "surgery_eye": surgery_eye,
                    "raw_data":    m,                # dict → JSONB
                })

    return patient_rows, report_rows


def build_dataframes(patient_rows, report_rows):
    df_patients = pd.DataFrame(patient_rows)
    df_reports  = pd.DataFrame(report_rows)

    # Postop rows are richer (have postOpSubmittedDate etc.) — keep them on conflict
    df_patients = (
        df_patients
        .sort_values("_from_postop_file")
        .drop_duplicates(subset="uhid", keep="last")
        .drop(columns=["_from_postop_file"])
    )

    # Many report IDs appear in both files; keep the postop-tagged version
    df_reports = (
        df_reports
        .sort_values("is_postop")
        .drop_duplicates(subset="report_id", keep="last")
    )

    # FIX 6: numpy.bool_ → Python bool so SQLAlchemy maps to BOOLEAN not array
    # Without this, PostgreSQL receives "{}" (empty array literal) for every row.
    df_reports["is_postop"] = df_reports["is_postop"].map(bool)

    # Timestamps
    for col in ("created_at", "updated_at", "postop_submitted_date"):
        if col in df_patients.columns:
            df_patients[col] = pd.to_datetime(df_patients[col], utc=True, errors="coerce")

    print(f"  Patients after dedup : {len(df_patients)}")
    print(f"  Reports  after dedup : {len(df_reports)}")
    print(f"  Postop reports       : {df_reports['is_postop'].sum()}")
    return df_patients, df_reports


# Schema 

def reset_schema(conn):
    conn.execute(text("DROP TABLE IF EXISTS reports  CASCADE;"))
    conn.execute(text("DROP TABLE IF EXISTS patients CASCADE;"))
    print("  Old tables dropped.")


def create_reports_table(conn):
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS reports (
            report_id    TEXT    PRIMARY KEY,
            uhid         TEXT    NOT NULL REFERENCES patients(uhid),
            report_type  TEXT,
            is_postop    BOOLEAN NOT NULL DEFAULT FALSE,
            lens_name    TEXT,
            surgery_eye  TEXT,
            raw_data     JSONB
        );
    """))
    conn.execute(text("CREATE INDEX IF NOT EXISTS idx_reports_uhid ON reports(uhid);"))
    conn.execute(text("CREATE INDEX IF NOT EXISTS idx_reports_type ON reports(report_type);"))
    conn.execute(text("CREATE INDEX IF NOT EXISTS idx_reports_raw  ON reports USING GIN(raw_data);"))


def create_views(conn):
    conn.execute(text("""
        CREATE OR REPLACE VIEW v_surgery_summary AS
        SELECT
            p.uhid,
            p.name,
            p.has_post_op_questionnaire,
            p.postop_submitted_date,
            r.report_id,
            r.is_postop,
            r.lens_name,
            r.surgery_eye,
            r.raw_data ->> 'surgeryDate'              AS surgery_date,
            r.raw_data ->> 'selectedCompany'           AS company,
            (r.raw_data ->> 'isPremiumLens')::boolean  AS is_premium_lens
        FROM patients p
        JOIN reports r ON r.uhid = p.uhid
        WHERE r.report_type = 'surgery_summary';
    """))


# Write to PostgreSQL

def write_patients(df, engine):
    df.to_sql("patients", engine, if_exists="append", index=False, method="multi")
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE patients ADD PRIMARY KEY (uhid);"))
    print(f"  ✓ patients : {len(df)} rows")


def write_reports(df, engine):
    df.to_sql(
        "reports", engine,
        if_exists="append",
        index=False,
        method="multi",
        dtype={
            "raw_data":  JSONB,
            "is_postop": Boolean,   # explicit mapping guards against future pandas changes
        },
    )
    print(f"  ✓ reports  : {len(df)} rows")


# ── Orchestration ─────────────────────────────────────────────────────────────

def run_pipeline():
    engine = get_engine()

    print("\n[1/4] Loading JSON …")
    patient_rows, report_rows = load_raw()

    print("\n[2/4] Building dataframes …")
    df_patients, df_reports = build_dataframes(patient_rows, report_rows)

    print("\n[3/4] Resetting schema …")
    with engine.begin() as conn:
        reset_schema(conn)

    print("\n[4/4] Writing to PostgreSQL …")
    write_patients(df_patients, engine)

    with engine.begin() as conn:
        create_reports_table(conn)
    write_reports(df_reports, engine)

    with engine.begin() as conn:
        create_views(conn)
    print("  ✓ v_surgery_summary view created")

    # Sanity check
    with engine.connect() as conn:
        n_pat  = conn.execute(text("SELECT COUNT(*) FROM patients")).scalar()
        n_rep  = conn.execute(text("SELECT COUNT(*) FROM reports")).scalar()
        n_post = conn.execute(text("SELECT COUNT(*) FROM reports WHERE is_postop")).scalar()
        n_surg = conn.execute(text(
            "SELECT COUNT(*) FROM reports WHERE report_type = 'surgery_summary'"
        )).scalar()
    print(f"\n  patients: {n_pat} | reports: {n_rep} "
          f"| is_postop=true: {n_post} | surgery_summary: {n_surg}")


if __name__ == "__main__":
    print("─── Clinical Data Pipeline Started ───")
    try:
        run_pipeline()
        print("─── Done ───")
    except Exception as exc:
        print(f"\n✗ Pipeline failed: {exc}", file=sys.stderr)
        raise
