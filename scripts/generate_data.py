
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path
from decimal import Decimal

# --------------------------------------------------
# Project configuration
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]
SOURCE_DIR = BASE_DIR / "data" / "source"

OUTPUT_FILE = SOURCE_DIR / "financial_transactions.csv"

TOTAL_RECORDS = 10000

random.seed(42)

# --------------------------------------------------
# Indian investor sample profiles
# Synthetic examples only
# --------------------------------------------------

INVESTORS = [
    ("INV1001", "Ravi Kumar", "Hyderabad", "Telangana"),
    ("INV1002", "Suresh Reddy", "Vijayawada", "Andhra Pradesh"),
    ("INV1003", "Priya Sharma", "Mumbai", "Maharashtra"),
    ("INV1004", "Anil Verma", "Delhi", "Delhi"),
    ("INV1005", "Lakshmi Devi", "Chennai", "Tamil Nadu"),
    ("INV1006", "Arjun Rao", "Bengaluru", "Karnataka"),
    ("INV1007", "Kiran Patel", "Ahmedabad", "Gujarat"),
    ("INV1008", "Meena Kumari", "Jaipur", "Rajasthan"),
    ("INV1009", "Venkatesh Rao", "Pune", "Maharashtra"),
    ("INV1010", "Sneha Reddy", "Warangal", "Telangana"),
    ("INV1011", "Rahul Singh", "Lucknow", "Uttar Pradesh"),
    ("INV1012", "Divya Nair", "Kochi", "Kerala"),
    ("INV1013", "Mahesh Babu", "Guntur", "Andhra Pradesh"),
    ("INV1014", "Pooja Gupta", "Kolkata", "West Bengal"),
    ("INV1015", "Sai Krishna", "Hyderabad", "Telangana"),
]

# Fictional AMC and scheme names
AMCS = [
    "BHARAT_GROWTH_AMC",
    "DECCAN_INVESTMENT_AMC",
    "INDIA_PRIME_AMC",
    "SOUTHERN_WEALTH_AMC",
]

SCHEMES = [
    ("SCH001", "Equity Growth Fund"),
    ("SCH002", "Large Cap Fund"),
    ("SCH003", "Balanced Advantage Fund"),
    ("SCH004", "Debt Income Fund"),
    ("SCH005", "ELSS Tax Saver Fund"),
]

PAYMENT_MODES = ["UPI", "NEFT", "RTGS", "NACH"]

TRANSACTION_TYPES = [
    "PURCHASE",
    "REDEMPTION",
    "SWITCH",
]

TRANSACTION_WEIGHTS = [70, 25, 5]

STATUSES = ["SUCCESS", "FAILED", "PENDING"]
STATUS_WEIGHTS = [94, 4, 2]


def generate_amount():

    # Simulated Indian rupee investment amounts.
    # Weighted towards smaller retail investments.

    amount_ranges = [
        (500, 5000),
        (5000, 25000),
        (25000, 100000),
        (100000, 500000),
    ]

    range_weights = [35, 40, 20, 5]

    selected_range = random.choices(
        amount_ranges,
        weights=range_weights,
        k=1
    )[0]

    amount = random.uniform(
        selected_range[0],
        selected_range[1]
    )

    return str(Decimal(str(amount)).quantize(
        Decimal("0.01")
    ))


def generate_transaction(transaction_number):

    investor = random.choice(INVESTORS)
    scheme = random.choice(SCHEMES)

    transaction_date = datetime.now() - timedelta(
        days=random.randint(0, 365)
    )

    transaction_type = random.choices(
        TRANSACTION_TYPES,
        weights=TRANSACTION_WEIGHTS,
        k=1
    )[0]

    status = random.choices(
        STATUSES,
        weights=STATUS_WEIGHTS,
        k=1
    )[0]

    return {
        "transaction_id": f"TXN{transaction_number:08d}",
        "investor_id": investor[0],
        "investor_name": investor[1],
        "city": investor[2],
        "state": investor[3],
        "folio_id": f"FOL{random.randint(10001, 15000)}",
        "amc_id": random.choice(AMCS),
        "scheme_id": scheme[0],
        "scheme_name": scheme[1],
        "transaction_type": transaction_type,
        "amount_inr": generate_amount(),
        "currency": "INR",
        "payment_mode": random.choice(PAYMENT_MODES),
        "transaction_date": transaction_date.strftime("%Y-%m-%d"),
        "status": status,
        "created_at": datetime.now().isoformat(timespec="seconds")
    }


def main():

    SOURCE_DIR.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "transaction_id",
        "investor_id",
        "investor_name",
        "city",
        "state",
        "folio_id",
        "amc_id",
        "scheme_id",
        "scheme_name",
        "transaction_type",
        "amount_inr",
        "currency",
        "payment_mode",
        "transaction_date",
        "status",
        "created_at"
    ]

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        for number in range(1, TOTAL_RECORDS + 1):
            writer.writerow(generate_transaction(number))

    print("Indian financial synthetic data generated.")
    print(f"Total transactions: {TOTAL_RECORDS}")
    print("Currency: INR")
    print(f"Output: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
