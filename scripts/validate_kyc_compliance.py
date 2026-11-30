
import csv
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]

TRANSACTION_FILE = (
    BASE_DIR / "data" / "source" / "financial_transactions.csv"
)
INVESTOR_FILE = (
    BASE_DIR / "data" / "source" / "investor_onboarding.csv"
)

REPORT_DIR = BASE_DIR / "data" / "gold" / "kyc_compliance"
EXCEPTION_FILE = REPORT_DIR / "kyc_compliance_exceptions.csv"
SUMMARY_FILE = REPORT_DIR / "kyc_compliance_summary.csv"

VALID_KYC_STATUSES = {"VERIFIED", "PENDING", "REJECTED"}

EXCEPTION_FIELDS = [
    "transaction_id",
    "investor_id",
    "folio_id",
    "amc_id",
    "scheme_id",
    "transaction_type",
    "transaction_date",
    "transaction_status",
    "kyc_status",
    "amount_inr",
    "exception_type",
    "review_priority",
]


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Input file not found: {path}")

    with path.open("r", newline="", encoding="utf-8-sig") as file:
        return list(csv.DictReader(file))


def load_investor_kyc():
    rows = read_csv(INVESTOR_FILE)
    investors = {}

    for row in rows:
        investor_id = row["investor_id"].strip()
        kyc_status = row["kyc_status"].strip().upper()

        if not investor_id:
            raise ValueError("Blank investor_id in Investor Master")

        if investor_id in investors:
            raise ValueError(f"Duplicate investor_id: {investor_id}")

        investors[investor_id] = kyc_status

    return investors


def main():
    investors = load_investor_kyc()
    transactions = read_csv(TRANSACTION_FILE)

    exceptions = []
    summary = defaultdict(lambda: {
        "transaction_count": 0,
        "total_amount_inr": Decimal("0.00"),
    })

    total_amount = Decimal("0.00")

    for tx in transactions:
        investor_id = tx["investor_id"].strip()
        transaction_status = tx["status"].strip().upper()
        amount = Decimal(tx["amount_inr"].strip())

        total_amount += amount

        kyc_status = investors.get(investor_id)

        exception_type = None
        priority = None

        if kyc_status is None:
            exception_type = "INVESTOR_NOT_FOUND"
            priority = "DATA_QUALITY_REVIEW"

        elif kyc_status not in VALID_KYC_STATUSES:
            exception_type = "INVALID_KYC_STATUS"
            priority = "DATA_QUALITY_REVIEW"

        elif transaction_status == "SUCCESS":
            if kyc_status == "REJECTED":
                exception_type = "REJECTED_KYC_SUCCESS_TRANSACTION"
                priority = "HIGH_REVIEW"

            elif kyc_status == "PENDING":
                exception_type = "PENDING_KYC_SUCCESS_TRANSACTION"
                priority = "POLICY_REVIEW"

        if exception_type:
            exceptions.append({
                "transaction_id": tx["transaction_id"],
                "investor_id": investor_id,
                "folio_id": tx["folio_id"],
                "amc_id": tx["amc_id"],
                "scheme_id": tx["scheme_id"],
                "transaction_type": tx["transaction_type"],
                "transaction_date": tx["transaction_date"],
                "transaction_status": transaction_status,
                "kyc_status": kyc_status or "UNKNOWN",
                "amount_inr": f"{amount:.2f}",
                "exception_type": exception_type,
                "review_priority": priority,
            })

            key = (exception_type, priority, kyc_status or "UNKNOWN")
            summary[key]["transaction_count"] += 1
            summary[key]["total_amount_inr"] += amount

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    with EXCEPTION_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=EXCEPTION_FIELDS)
        writer.writeheader()
        writer.writerows(exceptions)

    summary_fields = [
        "exception_type",
        "review_priority",
        "kyc_status",
        "transaction_count",
        "total_amount_inr",
    ]

    with SUMMARY_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=summary_fields)
        writer.writeheader()

        for key, values in sorted(summary.items()):
            exception_type, priority, kyc_status = key

            writer.writerow({
                "exception_type": exception_type,
                "review_priority": priority,
                "kyc_status": kyc_status,
                "transaction_count": values["transaction_count"],
                "total_amount_inr": f"{values['total_amount_inr']:.2f}",
            })

    print("\n===== KYC COMPLIANCE EXCEPTION REPORT =====")
    print("Investor Master records:", len(investors))
    print("Transactions checked:", len(transactions))
    print("Total transaction amount INR:", f"{total_amount:.2f}")

    print("\nEXCEPTION SUMMARY")

    for key, values in sorted(summary.items()):
        exception_type, priority, kyc_status = key

        print(
            f"{exception_type} | "
            f"Count: {values['transaction_count']} | "
            f"Amount INR: {values['total_amount_inr']:.2f}"
        )

    print("\nTotal exception records:", len(exceptions))
    print("Exception report:", EXCEPTION_FILE)
    print("Summary report:", SUMMARY_FILE)

    print(
        "\nNOTE: Current KYC status is compared with historical "
        "transactions. Effective-date KYC history is not available; "
        "these are potential exceptions requiring review."
    )

    print("\n===== VALIDATION COMPLETED =====")


if __name__ == "__main__":
    main()
