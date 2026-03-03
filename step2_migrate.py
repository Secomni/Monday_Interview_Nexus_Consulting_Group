"""
step2_migrate.py
----------------
Step 2 of the Monday.com migration pipeline.

Reads engagements_clean.csv and deliverables_clean.csv produced by Step 1
and populates the existing Monday.com Engagements and Deliverables boards
via the GraphQL API.

Failed rows are skipped, logged to migration_errors.csv, and a summary
is printed at the end.

Usage:
  python step2_migrate.py

.env required keys:
  MONDAY_API_TOKEN        - Your Monday.com API token
  ENGAGEMENTS_BOARD_ID    - Board ID for the Engagements board
  DELIVERABLES_BOARD_ID   - Board ID for the Deliverables board
"""

import json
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

# Delay between API calls (seconds) to respect Monday.com rate limits
API_DELAY = 0.3


# ---------------------------------------------------------------------------
# 1. COLUMN ID MAPPINGS
# ---------------------------------------------------------------------------

ENGAGEMENT_COLUMN_MAP = {
    "client_name":        "text_mm12ghd5",
    "engagement_lead":    "text_mm13d30n",
    "project_timeline":   "project_timeline",   # special — built from start_date + end_date
    "budget":             "numeric_mm12evdh",
    "engagement_status":  "project_status",
}

DELIVERABLE_COLUMN_MAP = {
    "deliverable_status": "color_mm128tc2",
    "assigned_to":        "text_mm13m1j3",
    "due_date":           "date_mm12v9ae",
    "hours_estimated":    "numeric_mm12x1nj",
    "priority":           "color_mm12jtyc",
    "engagement_name":    "text_mm13jfeg",
}


# ---------------------------------------------------------------------------
# 2. STATUS LABEL MAPPINGS
# Monday.com status columns require the exact label string as configured
# on the board. These must match what is set up in your board's status column.
# ---------------------------------------------------------------------------

ENGAGEMENT_STATUS_LABELS = {
    "Active":      "Active",
    "Complete":    "Complete",
    "On Hold":     "On Hold",
    "Not Started": "Not Started",
}

DELIVERABLE_STATUS_LABELS = {
    "To Do":      "To Do",
    "In Progress": "In Progress",
    "In Review":  "In Review",
    "Done":       "Done",
}

PRIORITY_LABELS = {
    "High":   "High",
    "Medium": "Medium",
    "Low":    "Low",
}


# ---------------------------------------------------------------------------
# 3. GRAPHQL API HELPER
# ---------------------------------------------------------------------------

def run_query(query: str, variables: dict = None) -> dict:
    """
    Execute a GraphQL query/mutation against the Monday.com API.
    Returns the parsed JSON response.
    Raises on HTTP errors.
    """
    payload = {"query": query}
    if variables:
        payload["variables"] = variables

    response = requests.post(API_URL, headers=HEADERS, json=payload)
    response.raise_for_status()
    return response.json()


# ---------------------------------------------------------------------------
# 4. COLUMN VALUE BUILDERS
# Each Monday.com column type requires a specific JSON structure.
# ---------------------------------------------------------------------------

def build_text_value(value: str) -> str:
    return str(value).strip()


def build_number_value(value) -> str:
    try:
        return str(float(str(value).replace(",", "").strip()))
    except ValueError:
        return ""


def build_date_value(value: str) -> dict:
    """
    Converts MM/DD/YYYY to the Monday.com date format: {"date": "YYYY-MM-DD"}
    """
    try:
        parts = str(value).strip().split("/")
        if len(parts) == 3:
            month, day, year = parts
            return {"date": f"{year}-{month.zfill(2)}-{day.zfill(2)}"}
    except Exception:
        pass
    return {"date": ""}


def build_timeline_value(start: str, end: str) -> dict:
    """
    Converts two MM/DD/YYYY dates to Monday.com timeline format:
    {"from": "YYYY-MM-DD", "to": "YYYY-MM-DD"}
    """
    def convert(date_str):
        try:
            parts = str(date_str).strip().split("/")
            if len(parts) == 3:
                month, day, year = parts
                return f"{year}-{month.zfill(2)}-{day.zfill(2)}"
        except Exception:
            pass
        return ""

    return {"from": convert(start), "to": convert(end)}


def build_status_value(label: str) -> dict:
    """
    Monday.com status columns are set by label string.
    {"label": "Active"}
    """
    return {"label": str(label).strip()}


# ---------------------------------------------------------------------------
# 5. CREATE A SINGLE ITEM
# ---------------------------------------------------------------------------

def create_item(board_id: str, item_name: str, column_values: dict) -> tuple[bool, str]:
    """
    Creates one item on a Monday.com board.
    Returns (success: bool, error_message: str)
    """
    mutation = """
    mutation CreateItem($boardId: ID!, $itemName: String!, $columnValues: JSON!) {
      create_item(
        board_id: $boardId,
        item_name: $itemName,
        column_values: $columnValues
      ) {
        id
      }
    }
    """
    variables = {
        "boardId": board_id,
        "itemName": item_name,
        "columnValues": json.dumps(column_values),
    }

    try:
        result = run_query(mutation, variables)
        if "errors" in result:
            return False, str(result["errors"])
        if not result.get("data", {}).get("create_item", {}).get("id"):
            return False, "No item ID returned — item may not have been created"
        return True, ""
    except Exception as e:
        return False, str(e)


# ---------------------------------------------------------------------------
# 6. MIGRATE ENGAGEMENTS
# ---------------------------------------------------------------------------

def migrate_engagements(df: pd.DataFrame) -> list[dict]:
    """
    Creates one Monday.com item per row in engagements_clean.csv.
    Returns a list of error dicts for any failed rows.
    """
    errors = []
    print(f"\n  Migrating {len(df)} engagements...")

    for i, row in df.iterrows():
        item_name = str(row["engagement_name"]).strip()

        # Build column values
        column_values = {}

        column_values[ENGAGEMENT_COLUMN_MAP["client_name"]] = \
            build_text_value(row.get("client_name", ""))

        column_values[ENGAGEMENT_COLUMN_MAP["engagement_lead"]] = \
            build_text_value(row.get("engagement_lead", ""))

        column_values[ENGAGEMENT_COLUMN_MAP["project_timeline"]] = \
            build_timeline_value(row.get("start_date", ""), row.get("end_date", ""))

        column_values[ENGAGEMENT_COLUMN_MAP["budget"]] = \
            build_number_value(row.get("budget", ""))

        status_label = ENGAGEMENT_STATUS_LABELS.get(
            str(row.get("engagement_status", "")).strip(), ""
        )
        if status_label:
            column_values[ENGAGEMENT_COLUMN_MAP["engagement_status"]] = \
                build_status_value(status_label)

        # Create the item
        success, error_msg = create_item(ENGAGEMENTS_BOARD_ID, item_name, column_values)

        if success:
            print(f"    ✅ [{i+1}/{len(df)}] {item_name}")
        else:
            print(f"    ❌ [{i+1}/{len(df)}] {item_name} — {error_msg}")
            errors.append({
                "board": "Engagements",
                "row_id": row.get("engagement_id", f"row_{i}"),
                "item_name": item_name,
                "error": error_msg,
            })

        time.sleep(API_DELAY)

    return errors


# ---------------------------------------------------------------------------
# 7. MIGRATE DELIVERABLES
# ---------------------------------------------------------------------------

def migrate_deliverables(df: pd.DataFrame) -> list[dict]:
    """
    Creates one Monday.com item per row in deliverables_clean.csv.
    Returns a list of error dicts for any failed rows.
    """
    errors = []
    print(f"\n  Migrating {len(df)} deliverables...")

    for i, row in df.iterrows():
        item_name = str(row["deliverable_name"]).strip()

        # Build column values
        column_values = {}

        del_status_label = DELIVERABLE_STATUS_LABELS.get(
            str(row.get("deliverable_status", "")).strip(), ""
        )
        if del_status_label:
            column_values[DELIVERABLE_COLUMN_MAP["deliverable_status"]] = \
                build_status_value(del_status_label)

        column_values[DELIVERABLE_COLUMN_MAP["assigned_to"]] = \
            build_text_value(row.get("assigned_to", ""))

        column_values[DELIVERABLE_COLUMN_MAP["due_date"]] = \
            build_date_value(row.get("due_date", ""))

        column_values[DELIVERABLE_COLUMN_MAP["hours_estimated"]] = \
            build_number_value(row.get("hours_estimated", ""))

        priority_label = PRIORITY_LABELS.get(
            str(row.get("priority", "")).strip(), ""
        )
        if priority_label:
            column_values[DELIVERABLE_COLUMN_MAP["priority"]] = \
                build_status_value(priority_label)

        column_values[DELIVERABLE_COLUMN_MAP["engagement_name"]] = \
            build_text_value(row.get("engagement_name", ""))

        # Create the item
        success, error_msg = create_item(DELIVERABLES_BOARD_ID, item_name, column_values)

        if success:
            print(f"    ✅ [{i+1}/{len(df)}] {item_name}")
        else:
            print(f"    ❌ [{i+1}/{len(df)}] {item_name} — {error_msg}")
            errors.append({
                "board": "Deliverables",
                "row_id": row.get("deliverable_id", f"row_{i}"),
                "item_name": item_name,
                "error": error_msg,
            })

        time.sleep(API_DELAY)

    return errors


# ---------------------------------------------------------------------------
# 8. SAVE ERRORS
# ---------------------------------------------------------------------------

def save_errors(errors: list[dict]) -> None:
    if errors:
        pd.DataFrame(errors).to_csv("migration_errors.csv", index=False)
    else:
        pd.DataFrame(
            columns=["board", "row_id", "item_name", "error"]
        ).to_csv("migration_errors.csv", index=False)


# ---------------------------------------------------------------------------
# 9. SUMMARY REPORT
# ---------------------------------------------------------------------------

def print_summary(
    eng_total: int, eng_errors: int,
    del_total: int, del_errors: int
) -> None:
    print("\n" + "=" * 50)
    print("  STEP 2 — MIGRATION SUMMARY")
    print("=" * 50)
    print(f"  Engagements board:")
    print(f"    ✅ Created:  {eng_total - eng_errors}")
    print(f"    ❌ Failed:   {eng_errors}")
    print(f"  Deliverables board:")
    print(f"    ✅ Created:  {del_total - del_errors}")
    print(f"    ❌ Failed:   {del_errors}")
    if eng_errors + del_errors > 0:
        print(f"\n  ⚠️  {eng_errors + del_errors} total errors saved to migration_errors.csv")
    else:
        print(f"\n  ✅ All items migrated successfully")
    print("=" * 50 + "\n")


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    # Load clean CSVs from Step 1
    print("\nLoading clean data from Step 1...")

    if not os.path.exists("engagements_clean.csv"):
        raise FileNotFoundError("engagements_clean.csv not found — run step1_parse.py first.")
    if not os.path.exists("deliverables_clean.csv"):
        raise FileNotFoundError("deliverables_clean.csv not found — run step1_parse.py first.")

    engagements_df = pd.read_csv("engagements_clean.csv")
    deliverables_df = pd.read_csv("deliverables_clean.csv")

    print(f"  ✅ Engagements loaded: {len(engagements_df)}")
    print(f"  ✅ Deliverables loaded: {len(deliverables_df)}")

    # Migrate
    eng_errors = migrate_engagements(engagements_df)
    del_errors = migrate_deliverables(deliverables_df)

    # Save errors
    all_errors = eng_errors + del_errors
    save_errors(all_errors)

    # Print summary
    print_summary(
        eng_total=len(engagements_df),
        eng_errors=len(eng_errors),
        del_total=len(deliverables_df),
        del_errors=len(del_errors),
    )


if __name__ == "__main__":
    main()
