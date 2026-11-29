"""Shared date boundaries for the synthetic financial data snapshot.

Update this module when intentionally creating a new dataset snapshot. Both
transaction generation and NAV generation import these values so transactions
cannot be dated outside the generated NAV coverage window.
"""

from datetime import date

DATA_START_DATE = date(2025, 11, 28)
DATA_AS_OF_DATE = date(2026, 11, 27)
