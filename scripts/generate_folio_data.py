
import csv
import random
from datetime import date, timedelta
from pathlib import Path


# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

RANDOM_SEED = 20261128
TOTAL_INVESTORS = 10000
TOTAL_FOLIOS = 12000

random.seed(RANDOM_SEED)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = PROJECT_ROOT / "data" / "source" / "folio_master.csv"

OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. VERIFIED AMC AND SCHEME MAPPING
# --------------------------------------------------

AMC_SCHEMES = {
    "BHARAT_GROWTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "DECCAN_INVESTMENT_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "INDIA_PRIME_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "SOUTHERN_WEALTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
}


# --------------------------------------------------
# 3. FOLIO BUSINESS CONFIGURATION
# --------------------------------------------------

HOLDING_MODES = ["SINGLE", "JOINT"]
NOMINEE_STATUSES = ["YES", "NO"]
FOLIO_STATUSES = ["ACTIVE", "INACTIVE"]

START_DATE = date(2024, 1, 1)
END_DATE = date(2026, 11, 27)

DATE_RANGE_DAYS = (END_DATE - START_DATE).days

SCHEME_COMBINATIONS = [
    (amc_id, scheme_id, scheme_name)
    for amc_id, schemes in AMC_SCHEMES.items()
    for scheme_id, scheme_name in schemes.items()
]


# --------------------------------------------------
# 4. GENERATE INVESTOR IDS
# --------------------------------------------------

investor_ids = [
    f"INV{i:05d}"
    for i in range(1, TOTAL_INVESTORS + 1)
]


# --------------------------------------------------
# 5. ASSIGN FOLIOS TO INVESTORS
# --------------------------------------------------

# Every investor receives one folio.
folio_investors = investor_ids.copy()

# Additional 2,000 folios are assigned to
# randomly selected investors.
additional_folios = random.choices(
    investor_ids,
    k=TOTAL_FOLIOS - TOTAL_INVESTORS
)

folio_investors.extend(additional_folios)

random.shuffle(folio_investors)


# --------------------------------------------------
# 6. GENERATE FOLIO RECORDS
# --------------------------------------------------

records = []

for index, investor_id in enumerate(folio_investors, start=1):

    folio_id = f"FOLIO{index:06d}"

    amc_id, scheme_id, scheme_name = random.choice(
        SCHEME_COMBINATIONS
    )

    folio_open_date = (
        START_DATE
        + timedelta(
            days=random.randint(0, DATE_RANGE_DAYS)
        )
    )

    holding_mode = random.choice(HOLDING_MODES)
    nominee_status = random.choice(NOMINEE_STATUSES)
    status = random.choices(
        FOLIO_STATUSES,
        weights=[90, 10],
        k=1
    )[0]

    records.append({
        "folio_id": folio_id,
        "investor_id": investor_id,
        "amc_id": amc_id,
        "scheme_id": scheme_id,
        "scheme_name": scheme_name,
        "folio_open_date": folio_open_date.isoformat(),
        "holding_mode": holding_mode,
        "nominee_status": nominee_status,
        "status": status,
    })


# --------------------------------------------------
# 7. WRITE CSV FILE
# --------------------------------------------------

fieldnames = [
    "folio_id",
    "investor_id",
    "amc_id",
    "scheme_id",
    "scheme_name",
    "folio_open_date",
    "holding_mode",
    "nominee_status",
    "status",
]

with OUTPUT_FILE.open(
    mode="w",
    newline="",
    encoding="utf-8"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=fieldnames
    )

    writer.writeheader()
    writer.writerows(records)


# --------------------------------------------------
# 8. VALIDATE GENERATED DATA
# --------------------------------------------------

unique_folios = len({
    record["folio_id"] for record in records
})

unique_investors = len({
    record["investor_id"] for record in records
})

print("======================================")
print("FOLIO DATA GENERATION COMPLETED")
print("======================================")
print("Total Folios:", len(records))
print("Unique Folio IDs:", unique_folios)
print("Investors with Folios:", unique_investors)
print("AMC-Scheme Combinations:", len(SCHEME_COMBINATIONS))
print("Output File:", OUTPUT_FILE)

assert len(records) == TOTAL_FOLIOS
assert unique_folios == TOTAL_FOLIOS
assert unique_investors == TOTAL_INVESTORS

print("All generation validations PASSED.")
