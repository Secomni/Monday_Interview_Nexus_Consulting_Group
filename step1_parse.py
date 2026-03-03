"""
step1_parse.py
--------------
Step 1 of the Monday.com migration pipeline.

Parses the raw Smartsheet CSV export, handles embedded line breaks,
normalizes status values, deduplicates engagements, runs data quality
checks, and outputs three clean files ready for Step 2.

Outputs:
  - engagements_clean.csv       : One row per unique engagement
  - deliverables_clean.csv      : One row per deliverable, with engagement_name as join key
  - data_quality_issues.csv     : Flagged rows with issue_reason column

Usage:
  python step1_parse.py
"""

import csv
import io
import os
from dotenv import load_dotenv
import pandas as pd

# ---------------------------------------------------------------------------
# 0. CONFIG
# ---------------------------------------------------------------------------

load_dotenv()

API_TOKEN = os.getenv("MONDAY_API_TOKEN")
CSV_FILE_PATH = os.getenv("CSV_FILE_PATH")

if not API_TOKEN:
    raise EnvironmentError("MONDAY_API_TOKEN not found in .env file.")
if not CSV_FILE_PATH:
    raise EnvironmentError("CSV_FILE_PATH not found in .env file.")


# ---------------------------------------------------------------------------
# 1. COLUMN MAPPING
# Maps raw CSV headers → internal field names used throughout this pipeline
# ---------------------------------------------------------------------------

COLUMN_MAP = {
    "engagement_id":     "engagement_id",
    "engagement_name":   "engagement_name",
    "client":            "client_name",
    "engagement_lead":   "engagement_lead",
    "engagement_start":  "start_date",
    "engagement_end":    "end_date",
    "budget":            "budget",
    "engagement_status": "engagement_status",
    "deliverable_id":    "deliverable_id",
    "deliverable_name":  "deliverable_name",
    "assignee":          "assigned_to",
    "due_date":          "due_date",
    "priority":          "priority",
    "deliverable_status":"deliverable_status",
    "hours_estimated":   "hours_estimated",
}

# Columns that belong to the engagement (used for deduplication + split)
ENGAGEMENT_COLS = [
    "engagement_id",
    "engagement_name",
    "client_name",
    "engagement_lead",
    "start_date",
    "end_date",
    "budget",
    "engagement_status",
]

# Columns that belong to the deliverable
DELIVERABLE_COLS = [
    "deliverable_id",
    "deliverable_name",
    "engagement_name",   # join key back to engagements
    "assigned_to",
    "due_date",
    "priority",
    "deliverable_status",
    "hours_estimated",
]


# ---------------------------------------------------------------------------
# 2. STATUS NORMALIZATION MAPS
# ---------------------------------------------------------------------------

ENGAGEMENT_STATUS_MAP = {
    "in progress": "Active",
    "active":      "Active",
    "complete":    "Complete",
    "done":        "Complete",
    "on hold":     "On Hold",
    "not started": "Not Started",
}

DELIVERABLE_STATUS_MAP = {
    "to do":        "To Do",
    "not started":  "To Do",
    "in progress":  "In Progress",
    "working on it":"In Progress",
    "in review":    "In Review",
    "done":         "Done",
}


# ---------------------------------------------------------------------------
# 3. PARSE RAW FILE — handle embedded line breaks
# ---------------------------------------------------------------------------

def load_and_reassemble(filepath: str) -> pd.DataFrame:
    """
    Reads the raw CSV as plain text, strips blank lines, rejoins physical
    lines that are continuations of a previous logical row (i.e. lines that
    do not start with the header token or 'ENG-'), then parses the result
    as a proper CSV.
    """
    with open(filepath, "r", encoding="utf-8-sig") as f:
        raw_lines = f.readlines()

    logical_lines = []

    for line in raw_lines:
        stripped = line.rstrip("\r\n")

        # Skip blank lines
        if not stripped.strip():
            continue

        # A new logical row starts with the header or an engagement ID
        if stripped.startswith("engagement_id") or stripped.startswith("ENG-"):
            logical_lines.append(stripped)
        else:
            # This is a continuation — append to the previous logical line
            if logical_lines:
                logical_lines[-1] = logical_lines[-1] + " " + stripped.lstrip()
            else:
                # Edge case: continuation before any logical line (shouldn't happen)
                logical_lines.append(stripped)

    # The header line may also have wrapped, introducing spaces into column names.
    # Clean the header row by removing all spaces from column names only.
    if logical_lines:
        header_parts = logical_lines[0].split(",")
        cleaned_header = ",".join(p.replace(" ", "") for p in header_parts)
        logical_lines[0] = cleaned_header

    # Parse the reassembled lines as CSV
    csv_text = "\n".join(logical_lines)
    reader = csv.DictReader(io.StringIO(csv_text))
    rows = list(reader)

    df = pd.DataFrame(rows)
    return df


# ---------------------------------------------------------------------------
# 4. RENAME COLUMNS
# ---------------------------------------------------------------------------

def rename_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename raw CSV headers to internal field names via COLUMN_MAP."""
    # Strip whitespace from column names first
    df.columns = [c.strip() for c in df.columns]
    missing = [c for c in COLUMN_MAP if c not in df.columns]
    if missing:
        raise ValueError(f"Expected columns not found in CSV: {missing}")
    return df.rename(columns=COLUMN_MAP)


# ---------------------------------------------------------------------------
# 5. NORMALIZE STATUS VALUES
# ---------------------------------------------------------------------------

def normalize_statuses(df: pd.DataFrame) -> tuple[pd.DataFrame, list[dict]]:
    """
    Normalize engagement_status and deliverable_status to canonical values.
    Returns the updated dataframe and a list of issue dicts for unrecognized values.
    """
    issues = []

    def normalize(value, mapping, field_name, row_id):
        key = str(value).strip().lower()
        if key in mapping:
            return mapping[key], None
        else:
            return value, {
                "row_id": row_id,
                "field": field_name,
                "raw_value": value,
                "issue_reason": f"Unrecognized {field_name} value: '{value}'"
            }

    norm_eng_statuses = []
    norm_del_statuses = []

    for _, row in df.iterrows():
        row_id = row.get("deliverable_id", "unknown")

        eng_val, eng_issue = normalize(
            row["engagement_status"], ENGAGEMENT_STATUS_MAP, "engagement_status", row_id
        )
        norm_eng_statuses.append(eng_val)
        if eng_issue:
            issues.append(eng_issue)

        del_val, del_issue = normalize(
            row["deliverable_status"], DELIVERABLE_STATUS_MAP, "deliverable_status", row_id
        )
        norm_del_statuses.append(del_val)
        if del_issue:
            issues.append(del_issue)

    df["engagement_status"] = norm_eng_statuses
    df["deliverable_status"] = norm_del_statuses

    return df, issues


# ---------------------------------------------------------------------------
# 6. SPLIT INTO ENGAGEMENTS + DELIVERABLES
# ---------------------------------------------------------------------------

def split_dataframes(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Split the flat dataframe into:
      - engagements_df : deduplicated on engagement_name
      - deliverables_df: one row per deliverable, retaining engagement_name as join key
    """
    deliverables_df = df[DELIVERABLE_COLS].copy()

    # Deduplicate engagements — first occurrence wins
    engagements_df = df[ENGAGEMENT_COLS].drop_duplicates(
        subset="engagement_name", keep="first"
    ).reset_index(drop=True)

    return engagements_df, deliverables_df


# ---------------------------------------------------------------------------
# 7. CHECK FOR INCONSISTENT ENGAGEMENT DATA ACROSS DUPLICATE ROWS
# ---------------------------------------------------------------------------

def check_engagement_consistency(df: pd.DataFrame) -> list[dict]:
    """
    For each engagement_name that appears more than once, check whether
    the engagement-level fields are consistent across all rows.
    Flags any inconsistencies as data quality issues.
    """
    issues = []
    check_cols = [c for c in ENGAGEMENT_COLS if c != "engagement_name"]

    grouped = df.groupby("engagement_name")
    for eng_name, group in grouped:
        for col in check_cols:
            unique_vals = group[col].unique()
            if len(unique_vals) > 1:
                issues.append({
                    "row_id": eng_name,
                    "field": col,
                    "raw_value": str(list(unique_vals)),
                    "issue_reason": (
                        f"Inconsistent '{col}' values across rows for "
                        f"engagement '{eng_name}': {list(unique_vals)}"
                    )
                })

    return issues


# ---------------------------------------------------------------------------
# 8. DATA QUALITY CHECKS ON DELIVERABLES
# ---------------------------------------------------------------------------

def check_deliverable_quality(
    deliverables_df: pd.DataFrame,
    engagements_df: pd.DataFrame
) -> list[dict]:
    """
    Flag deliverable rows with:
      - Missing assigned_to
      - Missing due_date
      - engagement_name not found in engagements (orphan)
    """
    issues = []
    valid_engagements = set(engagements_df["engagement_name"])

    for _, row in deliverables_df.iterrows():
        row_id = row.get("deliverable_id", "unknown")

        if not str(row.get("assigned_to", "")).strip():
            issues.append({
                "row_id": row_id,
                "field": "assigned_to",
                "raw_value": "",
                "issue_reason": "Missing assignee"
            })

        if not str(row.get("due_date", "")).strip():
            issues.append({
                "row_id": row_id,
                "field": "due_date",
                "raw_value": "",
                "issue_reason": "Missing due date"
            })

        if row["engagement_name"] not in valid_engagements:
            issues.append({
                "row_id": row_id,
                "field": "engagement_name",
                "raw_value": row["engagement_name"],
                "issue_reason": (
                    f"Orphaned deliverable — engagement '{row['engagement_name']}' "
                    f"not found in engagements"
                )
            })

    return issues


# ---------------------------------------------------------------------------
# 9. SAVE OUTPUTS
# ---------------------------------------------------------------------------

def save_outputs(
    engagements_df: pd.DataFrame,
    deliverables_df: pd.DataFrame,
    issues: list[dict],
    engagements_raw: pd.DataFrame = None,
    deliverables_raw: pd.DataFrame = None,
) -> None:
    engagements_df.to_csv("engagements_clean.csv", index=False)
    deliverables_df.to_csv("deliverables_clean.csv", index=False)

    # Pre-normalization snapshots — original keywords intact, used by step3_validate.py
    if engagements_raw is not None:
        engagements_raw.to_csv("engagements_raw.csv", index=False)
    if deliverables_raw is not None:
        deliverables_raw.to_csv("deliverables_raw.csv", index=False)

    if issues:
        issues_df = pd.DataFrame(issues)
        issues_df.to_csv("data_quality_issues.csv", index=False)
    else:
        # Write an empty file with headers so it's clear no issues were found
        pd.DataFrame(columns=["row_id", "field", "raw_value", "issue_reason"]).to_csv(
            "data_quality_issues.csv", index=False
        )


# ---------------------------------------------------------------------------
# 10. SUMMARY REPORT
# ---------------------------------------------------------------------------

def print_summary(
    raw_df: pd.DataFrame,
    engagements_df: pd.DataFrame,
    deliverables_df: pd.DataFrame,
    issues: list[dict]
) -> None:
    print("\n" + "=" * 50)
    print("  STEP 1 — PARSE & DEDUPLICATE SUMMARY")
    print("=" * 50)
    print(f"  ✅ Raw rows loaded:          {len(raw_df)}")
    print(f"  ✅ Unique engagements found: {len(engagements_df)}")
    print(f"  ✅ Deliverables:             {len(deliverables_df)}")
    if issues:
        print(f"  ⚠️  Data quality issues:     {len(issues)} (saved to data_quality_issues.csv)")
    else:
        print(f"  ✅ Data quality issues:      0")
    print("=" * 50)
    print("\n  Output files:")
    print("    📄 engagements_clean.csv")
    print("    📄 deliverables_clean.csv")
    print("    📄 engagements_raw.csv")
    print("    📄 deliverables_raw.csv")
    print("    📄 data_quality_issues.csv")
    print()


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    print(f"\nLoading CSV from: {CSV_FILE_PATH}")

    # 1. Parse raw file
    raw_df = load_and_reassemble(CSV_FILE_PATH)

    # 2. Rename columns
    df = rename_columns(raw_df)

    # 3. Snapshot pre-normalized data before status values are changed
    df_prenorm = df.copy()

    # 4. Normalize statuses
    df, status_issues = normalize_statuses(df)

    # 5. Check engagement consistency before deduplication
    consistency_issues = check_engagement_consistency(df)

    # 6. Split into engagements + deliverables (normalized)
    engagements_df, deliverables_df = split_dataframes(df)

    # 7. Split pre-normalized data the same way for raw output files
    engagements_raw, deliverables_raw = split_dataframes(df_prenorm)

    # 8. Check deliverable quality
    deliverable_issues = check_deliverable_quality(deliverables_df, engagements_df)

    # 9. Combine all issues
    all_issues = status_issues + consistency_issues + deliverable_issues

    # 10. Save outputs (both clean and raw)
    save_outputs(engagements_df, deliverables_df, all_issues, engagements_raw, deliverables_raw)

    # 11. Print summary
    print_summary(raw_df, engagements_df, deliverables_df, all_issues)


if __name__ == "__main__":
    main()
