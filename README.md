# Patient Data Pipeline

ETL pipeline that loads pre-op and post-op patient JSON exports into a PostgreSQL database running in Docker. Built with Python, pandas, and SQLAlchemy.

---

## Project structure

```
.
├── data/                                        # ← place your JSON files here (git-ignored)
│   ├── all_patients_encoded_sanitized.json
│   └── postop_patients_encoded_sanitized.json
├── pipeline.py          # ETL script
├── docker-compose.yml   # Postgres service + pipeline runner
├── Dockerfile           # Image for the pipeline container
├── requirements.txt     # Python dependencies
├── .env                 # DB credentials (git-ignored — copy from .env.example)
├── .env.example         # Safe template to commit
├── .gitignore
└── README.md
```

---

## Quick start

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd <repo-folder>

cp .env.example .env
# Edit .env and set your own POSTGRES_PASSWORD
```

### 2. Add your data files

```bash
mkdir data
cp /path/to/all_patients_encoded_sanitized.json     data/
cp /path/to/postop_patients_encoded_sanitized.json  data/
```

### 3. Run

```bash
docker compose up --build
```

The `db` container starts first. The `pipeline` container waits for Postgres to be healthy, then runs the ETL and exits with code 0. Expected output:

```
pipeline-1  | ─── Clinical Data Pipeline Started ───
pipeline-1  | [1/4] Loading JSON …
pipeline-1  | [2/4] Building dataframes …
pipeline-1  |   Patients after dedup : 719
pipeline-1  |   Reports  after dedup : 4312
pipeline-1  |   Postop reports       : 679
pipeline-1  | [3/4] Resetting schema …
pipeline-1  | [4/4] Writing to PostgreSQL …
pipeline-1  |   ✓ patients : 719 rows
pipeline-1  |   ✓ reports  : 4312 rows
pipeline-1  |   ✓ v_surgery_summary view created
pipeline-1  | ─── Done ───
pipeline-1 exited with code 0
```

### 4. Connect with DBeaver

| Field    | Value          |
|----------|----------------|
| Host     | `localhost`    |
| Port     | `5432`         |
| Database | `patients_db`  |
| User     | `clinicuser`   |
| Password | *(from .env)*  |

The `db` container keeps running in the background after the pipeline exits. Stop it with `docker compose down`.

---

## Schema

### Tables

| Table | Rows | Description |
|-------|------|-------------|
| `patients` | 719 | One row per patient. PK: `uhid` |
| `reports` | 4,312 | All report types. FK → `patients.uhid`. Full measurements stored as `JSONB` |

### Views

| View | Description |
|------|-------------|
| `v_surgery_summary` | Joins `patients` + `surgery_summary` reports into one flat row per surgery |

### Key columns

**patients**

| Column | Type | Notes |
|--------|------|-------|
| `uhid` | TEXT PK | Unique patient identifier across both datasets |
| `has_post_op_questionnaire` | BOOLEAN | True for the ~102 patients with post-op records |
| `postop_submitted_date` | TIMESTAMPTZ | Populated only for post-op patients |
| `report_types` | TEXT[] | Array of report type strings present for this patient |

**reports**

| Column | Type | Notes |
|--------|------|-------|
| `report_id` | TEXT PK | Original report ID from source system |
| `report_type` | TEXT | `surgery_summary`, `specular`, `ascan`, `tearscopy`, `anterion`, `barycenter`, `preop_case_sheet`, `post_op_visit` |
| `is_postop` | BOOLEAN | True if this report came from the post-op export |
| `lens_name` | TEXT | Populated only for `surgery_summary` reports |
| `surgery_eye` | TEXT | `od`, `os`, or null — only on `surgery_summary` |
| `raw_data` | JSONB | Full measurements payload; GIN-indexed for field-level queries |

### Useful queries

```sql
-- Report type breakdown
SELECT report_type, COUNT(*) FROM reports GROUP BY 1 ORDER BY 2 DESC;

-- All post-op patients with their surgery lens
SELECT * FROM v_surgery_summary WHERE has_post_op_questionnaire = TRUE;

-- Query inside JSONB — e.g. find all specular reports with OD cell density > 2000
SELECT uhid, raw_data -> 'od' ->> 'cellDensity' AS od_cell_density
FROM reports
WHERE report_type = 'specular'
  AND (raw_data -> 'od' ->> 'cellDensity')::numeric > 2000;

-- Premium lens usage
SELECT lens_name, surgery_eye, COUNT(*)
FROM reports
WHERE report_type = 'surgery_summary'
  AND (raw_data ->> 'isPremiumLens')::boolean = TRUE
GROUP BY 1, 2
ORDER BY 3 DESC;
```

---

## Re-running the pipeline

The pipeline drops and recreates tables on every run, so it is fully idempotent.

```bash
# Re-run without rebuilding the image
docker compose up

# Full reset including the Postgres volume (wipes all data)
docker compose down -v && docker compose up --build
```

---

## Running locally (without Docker)

If you have a local Postgres instance:

```bash
pip install -r requirements.txt

# Edit .env: set DB_HOST=localhost, DB_SSLMODE=disable
python pipeline.py
```

---

## Notes on the data

- `UHID` is the join key between the two source files.
- `all_patients_encoded_sanitized.json` contains pre-op records (719 patients).
- `postop_patients_encoded_sanitized.json` contains post-op records (102 patients, all of whom also appear in the pre-op file).
- 679 report IDs appear in both files (same patients, same records re-exported). The pipeline deduplicates these, keeping the post-op tagged version.
- Sensitive values in both files have been encoded; field names (keys) are unchanged.
