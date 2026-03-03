"""
step3_validate.py
-----------------
Step 4 of the Monday.com migration pipeline.

Queries the live Monday.com Engagements and Deliverables boards and
cross-references them against the clean CSVs produced by Step 1.

Runs 5 validation checks:
  1. Row counts match between CSV and Monday.com
  2. No deliverables missing an engagement name
  3. No items missing critical fields (assignee, due date)
  4. Status values all mapped correctly
  5. No duplicate items created

Results are saved to validation_report.csv and a summary is printed
to the terminal.

Usage:
  python step3_validate.py

.env required keys:
  MONDAY_API_TOKEN        - Your Monday.com API token
  ENGAGEMENTS_BOARD_ID    - Board ID for the Engagements board
  DELIVERABLES_BOARD_ID   - Board ID for the Deliverables board
"""

import os
import time
import pandas as pd
import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# 0. CONFIG
# ---------------------------------------------------------------------------

load_dotenv()

API_TOKEN = os.getenv("MONDAY_API_TOKEN")
ENGAGEMENTS_BOARD_ID = os.getenv("ENGAGEMENTS_BOARD_ID")
DELIVERABLES_BOARD_ID = os.getenv("DELIVERABLES_BOARD_ID")

for key, val in [
    ("MONDAY_API_TOKEN", API_TOKEN),
    ("ENGAGEMENTS_BOARD_ID", ENGAGEMENTS_BOARD_ID),
    ("DELIVERABLES_BOARD_ID", DELIVERABLES_BOARD_ID),
]:
    if not val:
        raise EnvironmentError(f"{key} not found in .env file.")

API_URL = "https://api.monday.com/v2"
HEADERS = {
    "Authorization": API_TOKEN,
    "Content-Type": "application/json",
    "API-Version": "2024-01",
}

API_DELAY = 0.3

# ---------------------------------------------------------------------------
# 1. VALID STATUS VALUES
# These are the original Smartsheet keywords — before normalization.
# The validation compares Monday.com live data against engagements_raw.csv
# and deliverables_raw.csv which retain the original status values.
# ---------------------------------------------------------------------------

VALID_ENGAGEMENT_STATUSES = {"Active", "In Progress", "Complete", "Done", "On Hold", "Not Started"}
VALID_DELIVERABLE_STATUSES = {"To Do", "Not Started", "In Progress", "Working on it", "In Review", "Done"}

# ---------------------------------------------------------------------------
# 2. COLUMN IDS
# ---------------------------------------------------------------------------

ENG_COLS = {
    "client":            "text_mm12ghd5",
    "engagement_lead":   "text_mm13d30n",
    "engagement_status": "project_status",
}

DEL_COLS = {
    "deliverable_status": "color_mm128tc2",
    "assigned_to":        "text_mm13m1j3",
    "due_date":           "date_mm12v9ae",
    "hours_estimated":    "numeric_mm12x1nj",
    "priority":           "color_mm12jtyc",
    "engagement_name":    "text_mm13jfeg",
}


# ---------------------------------------------------------------------------
# 3. GRAPHQL API HELPER
# ---------------------------------------------------------------------------

def run_query(query: str, variables: dict = None) -> dict:
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    response = requests.post(API_URL, headers=HEADERS, json=payload)
    response.raise_for_status()
    return response.json()


# ---------------------------------------------------------------------------
# 4. FETCH ALL ITEMS FROM A BOARD (paginated)
# ---------------------------------------------------------------------------

def fetch_all_items(board_id: str) -> list[dict]:
    """
    Fetches all items from a board using cursor-based pagination.
    Returns a list of item dicts, each containing id, name, and column_values.
    """
    all_items = []
    cursor = None

    query_initial = """
    query GetItems($boardId: ID!) {
      boards(ids: [$boardId]) {
        items_page(limit: 100) {
          cursor
          items {
            id
            name
            column_values {
              id
              text
              value
            }
          }
        }
      }
    }
    """

    query_paginated = """
    query GetItemsPaginated($cursor: String!) {
      next_items_page(limit: 100, cursor: $cursor) {
        cursor
        items {
          id
          name
          column_values {
            id
            text
            value
          }
        }
      }
    }
    """

    # First page
    result = run_query(query_initial, {"boardId": board_id})
    page_data = result["data"]["boards"][0]["items_page"]
    all_items.extend(page_data["items"])
    cursor = page_data.get("cursor")
    time.sleep(API_DELAY)

    # Subsequent pages
    while cursor:
        result = run_query(query_paginated, {"cursor": cursor})
        page_data = result["data"]["next_items_page"]
        all_items.extend(page_data["items"])
        cursor = page_data.get("cursor")
        time.sleep(API_DELAY)

    return all_items


def get_column_value(item: dict, column_id: str) -> str:
    """Extract the text value of a specific column from an item."""
    for col in item.get("column_values", []):
        if col["id"] == column_id:
            return (col.get("text") or "").strip()
    return ""


# ---------------------------------------------------------------------------
# 5. VALIDATION CHECKS
# ---------------------------------------------------------------------------

def check_row_counts(
    eng_csv: pd.DataFrame,
    del_csv: pd.DataFrame,
    eng_live: list,
    del_live: list,
) -> tuple[list[dict], bool]:
    """Check 1 — Row counts match between CSV and Monday.com."""
    issues = []
    passed = True

    if len(eng_live) != len(eng_csv):
        issues.append({
            "board": "Engagements",
            "item_id": "",
            "item_name": "",
            "check": "Row Count",
            "field": "count",
            "value": str(len(eng_live)),
            "issue": (
                f"Engagement count mismatch — "
                f"CSV has {len(eng_csv)}, Monday.com has {len(eng_live)}"
            ),
        })
        passed = False

    if len(del_live) != len(del_csv):
        issues.append({
            "board": "Deliverables",
            "item_id": "",
            "item_name": "",
            "check": "Row Count",
            "field": "count",
            "value": str(len(del_live)),
            "issue": (
                f"Deliverable count mismatch — "
                f"CSV has {len(del_csv)}, Monday.com has {len(del_live)}"
            ),
        })
        passed = False

    return issues, passed


def check_missing_engagement_name(del_live: list) -> tuple[list[dict], bool]:
    """Check 2 — No deliverables missing an engagement name."""
    issues = []

    for item in del_live:
        eng_name = get_column_value(item, DEL_COLS["engagement_name"])
        if not eng_name:
            issues.append({
                "board": "Deliverables",
                "item_id": item["id"],
                "item_name": item["name"],
                "check": "Missing Engagement Name",
                "field": "engagement_name",
                "value": "",
                "issue": "Deliverable has no engagement name — will not link to an engagement",
            })

    return issues, len(issues) == 0


def check_missing_critical_fields(
    eng_live: list,
    del_live: list,
) -> tuple[list[dict], bool]:
    """Check 3 — No items missing critical fields."""
    issues = []

    # Engagements: client and engagement_lead must not be blank
    for item in eng_live:
        for field_key, col_id, label in [
            ("client",          ENG_COLS["client"],          "Client"),
            ("engagement_lead", ENG_COLS["engagement_lead"], "Engagement Lead"),
        ]:
            val = get_column_value(item, col_id)
            if not val:
                issues.append({
                    "board": "Engagements",
                    "item_id": item["id"],
                    "item_name": item["name"],
                    "check": "Missing Critical Field",
                    "field": label,
                    "value": "",
                    "issue": f"Engagement is missing '{label}'",
                })

    # Deliverables: assigned_to and due_date must not be blank
    for item in del_live:
        for field_key, col_id, label in [
            ("assigned_to", DEL_COLS["assigned_to"], "Assigned To"),
            ("due_date",    DEL_COLS["due_date"],    "Due Date"),
        ]:
            val = get_column_value(item, col_id)
            if not val:
                issues.append({
                    "board": "Deliverables",
                    "item_id": item["id"],
                    "item_name": item["name"],
                    "check": "Missing Critical Field",
                    "field": label,
                    "value": "",
                    "issue": f"Deliverable is missing '{label}'",
                })

    return issues, len(issues) == 0


def check_status_values(
    eng_live: list,
    del_live: list,
    eng_csv: pd.DataFrame,
    del_csv: pd.DataFrame,
) -> tuple[list[dict], bool]:
    """
    Check 4 — Status values compared between raw CSV (original keywords)
    and live Monday.com board values (normalized keywords).

    For every item, looks up the original raw status from the CSV and the
    live status from Monday.com and records both — whether they match or not.
    This makes the normalization mapping explicitly visible in the report.
    """
    issues = []

    # Build lookup: engagement_name -> original raw status
    eng_status_lookup = dict(
        zip(eng_csv["engagement_name"], eng_csv["engagement_status"])
    )
    # Build lookup: deliverable_name + engagement_name -> original raw status
    del_status_lookup = {
        (str(row["deliverable_name"]).strip(), str(row["engagement_name"]).strip()): row["deliverable_status"]
        for _, row in del_csv.iterrows()
    }

    for item in eng_live:
        live_status = get_column_value(item, ENG_COLS["engagement_status"])
        original_status = eng_status_lookup.get(item["name"].strip(), "NOT FOUND IN CSV")

        if live_status not in VALID_ENGAGEMENT_STATUSES:
            issues.append({
                "board": "Engagements",
                "item_id": item["id"],
                "item_name": item["name"],
                "check": "Status Mapping",
                "field": "engagement_status",
                "original_keyword": original_status,
                "live_value": live_status,
                "issue": (
                    f"Live status '{live_status}' is not a recognized normalized value. "
                    f"Original keyword was '{original_status}'."
                ),
            })
        else:
            # Record the mapping even when it's correct — makes normalization visible
            issues.append({
                "board": "Engagements",
                "item_id": item["id"],
                "item_name": item["name"],
                "check": "Status Mapping",
                "field": "engagement_status",
                "original_keyword": original_status,
                "live_value": live_status,
                "issue": "OK" if original_status != live_status else "OK — unchanged",
            })

    for item in del_live:
        live_status = get_column_value(item, DEL_COLS["deliverable_status"])
        eng_name = get_column_value(item, DEL_COLS["engagement_name"])
        key = (item["name"].strip(), eng_name.strip())
        original_status = del_status_lookup.get(key, "NOT FOUND IN CSV")

        if live_status not in VALID_DELIVERABLE_STATUSES:
            issues.append({
                "board": "Deliverables",
                "item_id": item["id"],
                "item_name": item["name"],
                "check": "Status Mapping",
                "field": "deliverable_status",
                "original_keyword": original_status,
                "live_value": live_status,
                "issue": (
                    f"Live status '{live_status}' is not a recognized normalized value. "
                    f"Original keyword was '{original_status}'."
                ),
            })
        else:
            issues.append({
                "board": "Deliverables",
                "item_id": item["id"],
                "item_name": item["name"],
                "check": "Status Mapping",
                "field": "deliverable_status",
                "original_keyword": original_status,
                "live_value": live_status,
                "issue": "OK" if original_status != live_status else "OK — unchanged",
            })

    errors = [i for i in issues if not i["issue"].startswith("OK")]
    return issues, len(errors) == 0


def check_duplicates(
    eng_live: list,
    del_live: list,
) -> tuple[list[dict], bool]:
    """Check 5 — No duplicate items."""
    issues = []

    # Engagements: duplicate names
    eng_names = [item["name"].strip() for item in eng_live]
    seen_eng = {}
    for item in eng_live:
        name = item["name"].strip()
        if eng_names.count(name) > 1:
            if name not in seen_eng:
                seen_eng[name] = True
                issues.append({
                    "board": "Engagements",
                    "item_id": item["id"],
                    "item_name": item["name"],
                    "check": "Duplicate Item",
                    "field": "engagement_name",
                    "value": name,
                    "issue": f"Duplicate engagement name '{name}' found on board",
                })

    # Deliverables: duplicate deliverable_name + engagement_name combinations
    del_keys = []
    for item in del_live:
        eng_name = get_column_value(item, DEL_COLS["engagement_name"])
        del_keys.append((item["name"].strip(), eng_name.strip()))

    seen_del = {}
    for item in del_live:
        eng_name = get_column_value(item, DEL_COLS["engagement_name"])
        key = (item["name"].strip(), eng_name.strip())
        if del_keys.count(key) > 1:
            if key not in seen_del:
                seen_del[key] = True
                issues.append({
                    "board": "Deliverables",
                    "item_id": item["id"],
                    "item_name": item["name"],
                    "check": "Duplicate Item",
                    "field": "deliverable_name + engagement_name",
                    "value": str(key),
                    "issue": (
                        f"Duplicate deliverable '{key[0]}' under "
                        f"engagement '{key[1]}' found on board"
                    ),
                })

    return issues, len(issues) == 0


# ---------------------------------------------------------------------------
# 6. SAVE REPORT
# ---------------------------------------------------------------------------

def save_report(issues: list[dict], status_mappings: list[dict]) -> None:
    # General issues report
    gen_columns = ["board", "item_id", "item_name", "check", "field", "value", "issue"]
    if issues:
        pd.DataFrame(issues, columns=gen_columns).to_csv("validation_report.csv", index=False)
    else:
        pd.DataFrame(columns=gen_columns).to_csv("validation_report.csv", index=False)

    # Status mapping report — always written, shows original vs normalized for every item
    map_columns = ["board", "item_id", "item_name", "check", "field", "original_keyword", "live_value", "issue"]
    if status_mappings:
        pd.DataFrame(status_mappings, columns=map_columns).to_csv("status_mapping_report.csv", index=False)
    else:
        pd.DataFrame(columns=map_columns).to_csv("status_mapping_report.csv", index=False)


# ---------------------------------------------------------------------------
# 7. LOGGER
# Prints to terminal and accumulates lines for the output text file.
# ---------------------------------------------------------------------------

_log_lines: list[str] = []


def log(line: str = "") -> None:
    """Print a line to the terminal and store it for the text file."""
    print(line)
    _log_lines.append(line)


def save_log() -> None:
    """Write all accumulated log lines to validation_summary.txt."""
    with open("validation_summary.txt", "w", encoding="utf-8") as f:
        f.write("\n".join(_log_lines))


# ---------------------------------------------------------------------------
# 8. SUMMARY REPORT
# ---------------------------------------------------------------------------

def print_summary(results: dict, total_issues: int) -> None:
    log("")
    log("=" * 55)
    log("  STEP 3 — VALIDATION SUMMARY")
    log("=" * 55)
    for check_name, (passed, issue_count) in results.items():
        status = "PASS" if passed else f"FAIL ({issue_count} issue{'s' if issue_count != 1 else ''})"
        log(f"  {status:<30} {check_name}")
    log("-" * 55)
    if total_issues > 0:
        log(
            f"  {total_issues} total issue{'s' if total_issues != 1 else ''} "
            f"found — saved to validation_report.csv"
        )
    else:
        log("  All checks passed — migration looks clean!")
    log("  Status keyword mappings saved to status_mapping_report.csv")
    log("=" * 55)
    log("")


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    # Load pre-normalization CSVs (original keywords intact)
    log("\nLoading raw CSVs from Step 1 (original keywords intact)...")
    if not os.path.exists("engagements_raw.csv"):
        raise FileNotFoundError("engagements_raw.csv not found — re-run step1_parse.py to generate it.")
    if not os.path.exists("deliverables_raw.csv"):
        raise FileNotFoundError("deliverables_raw.csv not found — re-run step1_parse.py to generate it.")

    eng_csv = pd.read_csv("engagements_raw.csv")
    del_csv = pd.read_csv("deliverables_raw.csv")
    log(f"  Raw CSV — Engagements: {len(eng_csv)}, Deliverables: {len(del_csv)}")

    # Fetch live board data
    log("\nFetching live data from Monday.com...")
    eng_live = fetch_all_items(ENGAGEMENTS_BOARD_ID)
    log(f"  Live — Engagements: {len(eng_live)}")
    del_live = fetch_all_items(DELIVERABLES_BOARD_ID)
    log(f"  Live — Deliverables: {len(del_live)}")

    # Run checks
    log("\nRunning validation checks...")
    all_issues = []
    results = {}

    issues, passed = check_row_counts(eng_csv, del_csv, eng_live, del_live)
    all_issues.extend(issues)
    results["Check 1 — Row Counts"] = (passed, len(issues))

    issues, passed = check_missing_engagement_name(del_live)
    all_issues.extend(issues)
    results["Check 2 — Missing Engagement Name"] = (passed, len(issues))

    issues, passed = check_missing_critical_fields(eng_live, del_live)
    all_issues.extend(issues)
    results["Check 3 — Missing Critical Fields"] = (passed, len(issues))

    issues, passed = check_status_values(eng_live, del_live, eng_csv, del_csv)
    status_mappings = issues  # all rows — OK and errors — go to status_mapping_report.csv
    status_errors = [i for i in issues if not i["issue"].startswith("OK")]
    all_issues.extend(status_errors)
    results["Check 4 — Status Mappings"] = (passed, len(status_errors))

    issues, passed = check_duplicates(eng_live, del_live)
    all_issues.extend(issues)
    results["Check 5 — Duplicates"] = (passed, len(issues))

    # Save report, print summary, and write log file
    save_report(all_issues, status_mappings)
    print_summary(results, len(all_issues))
    save_log()


if __name__ == "__main__":
    main()
