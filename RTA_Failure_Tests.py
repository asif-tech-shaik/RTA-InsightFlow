# ------------------------------------------------------------------
# RTA_Failure_Tests.py -- DELIBERATELY FAILING test cases
#
# Purpose: exercise the pipeline's FAILURE path. Every test below is
# engineered to FAIL: each asserts one of the RTA pipeline's data-quality
# rules (the same rules RTA_Pipeline_Common enforces in Silver and Gold)
# against fixture rows that BREAK the rule. The summary block at the end
# raises RuntimeError naming every failed test -- the same contract
# RTA_Pipeline_Tests uses -- so any run of this file fails and, inside a
# job, triggers the on-failure alert.
#
# Rules mirrored here (authoritative copies live in RTA_Pipeline_Common):
#   - NULL_TOKENS: '', 'null', 'none', 'n/a', 'na', 'nan' are not business keys
#   - VALID_TRANSACTION_TYPES: PURCHASE / REDEMPTION / SIP / SWITCH_IN /
#     SWITCH_OUT / DIVIDEND_REINVESTMENT
#   - VALID_TRANSACTION_STATUSES: SUCCESS / PENDING / REJECTED
#   - folio_number pattern ^FOL\d{8}$
#   - financial invariant |net_amount - (gross_amount + stamp_duty)| <= 0.02
#   - settlement_date must not precede transaction_date
#   - reconciliation invariant: bronze rows == valid + rejected
#   - Gold dims/fact must exclude PII columns (pan, bank, email, mobile,
#     address, ifsc, account, nominee ...)
#
# WARNING: this file is a FAILURE DEMO. Do NOT add it to any flow whose
# success you care about. Expected result of running it: FAIL.
#
# How to run (every option fails, by design):
#   1. Notebook cell:   %run ./RTA_Failure_Tests.py
#   2. Job task:        a Python-script task pointing at this file
#   3. Pipeline run:    schedule this file after the Gold step -- the run
#                      ends FAILED due to the failed test cases below
# ------------------------------------------------------------------

from datetime import datetime
import re

# --- minimal test framework (same shape as RTA_Pipeline_Tests) ----------
TESTS = []


def run_test(name, fn):
    """Collect results; the summary block below raises so the run FAILS."""
    try:
        fn()
        TESTS.append((name, "PASS", None))
        print(f"[PASS] {name}")
    except Exception as e:
        TESTS.append((name, "FAIL", f"{type(e).__name__}: {e}"))
        print(f"[FAIL] {name} -> {type(e).__name__}: {e}")


# --- pipeline rules mirrored from RTA_Pipeline_Common -----------------
NULL_TOKENS = {"", "null", "none", "n/a", "na", "nan"}
VALID_TRANSACTION_TYPES = {"PURCHASE", "REDEMPTION", "SIP", "SWITCH_IN",
                            "SWITCH_OUT", "DIVIDEND_REINVESTMENT"}
VALID_TRANSACTION_STATUSES = {"SUCCESS", "PENDING", "REJECTED"}
FOLIO_PATTERN = re.compile(r"^FOL\d{8}$")
FINANCIAL_TOLERANCE = 0.02
FORBIDDEN_PII_COLUMNS = {"pan", "pan_hash", "bank_account", "bank_account_hash",
                         "email", "email_id", "mobile", "mobile_number",
                         "address", "ifsc", "account_number", "nominee_name"}

# --- synthetic Silver output: every row violates at least one rule -----
BAD_SILVER_ROWS = [
    {"transaction_id": "TXNCA000000001", "folio_number": "FOL12345678",
     "transaction_type": "REFUND", "transaction_status": "CANCELLED",
     "gross_amount": 1000.00, "stamp_duty": 10.00, "net_amount": 900.00,
     "transaction_date": "31/02/2026", "settlement_date": "2026-10-31",
     "investor_id": "N/A"},
    # duplicate of the id above -> duplicate-transaction_id violation
    {"transaction_id": "TXNCA000000001", "folio_number": "FOL999",
     "transaction_type": "PURCHASE", "transaction_status": "SUCCESS",
     "gross_amount": 500.00, "stamp_duty": 5.00, "net_amount": 505.00,
     "transaction_date": "2026-11-02", "settlement_date": "2026-11-01",
     "investor_id": "INV0001234"},
]

# simulated reconciliation counters: 100 bronze rows but only 90 valid
# + 8 rejected = 98 accounted for -> 2 rows lost
BRONZE_ROWS, VALID_ROWS, REJECTED_ROWS = 100, 90, 8

# simulated Gold fact schema that leaked a PII column
GOLD_FACT_COLUMNS = {"transaction_sk", "date_key", "investor_sk", "scheme_sk",
                     "gross_amount", "net_amount", "pan_hash"}


# --- the failing test cases -------------------------------------------
def t_bronze_reconciliation_invariant():
    """bronze rows must equal valid + rejected (Silver's core invariant)."""
    assert BRONZE_ROWS == VALID_ROWS + REJECTED_ROWS, (
        f"reconciliation broken: {BRONZE_ROWS} bronze != "
        f"{VALID_ROWS} valid + {REJECTED_ROWS} rejected "
        f"({VALID_ROWS + REJECTED_ROWS}) -- rows lost between Bronze and Silver")


def t_no_duplicate_transaction_ids():
    ids = [r["transaction_id"] for r in BAD_SILVER_ROWS]
    assert len(ids) == len(set(ids)), "duplicate transaction_id reached Silver"


def t_transaction_type_is_valid():
    r = BAD_SILVER_ROWS[0]
    assert r["transaction_type"] in VALID_TRANSACTION_TYPES, (
        f"invalid transaction_type '{r['transaction_type']}' passed validation")


def t_transaction_status_is_valid():
    r = BAD_SILVER_ROWS[0]
    assert r["transaction_status"] in VALID_TRANSACTION_STATUSES, (
        f"invalid transaction_status '{r['transaction_status']}' passed validation")


def t_folio_number_format():
    r = BAD_SILVER_ROWS[1]
    assert FOLIO_PATTERN.fullmatch(r["folio_number"]), (
        f"folio_number '{r['folio_number']}' violates ^FOL\\d{{8}}$")


def t_transaction_date_is_parseable():
    r = BAD_SILVER_ROWS[0]
    # '31/02/2026' is not a real date -> ValueError, test fails
    datetime.strptime(r["transaction_date"], "%d/%m/%Y")


def t_business_key_is_not_a_null_token():
    r = BAD_SILVER_ROWS[0]
    # the real pipeline normalizes case before the null-token check
    key = str(r["investor_id"]).strip().lower()
    assert key not in NULL_TOKENS, (
        f"business key '{r['investor_id']}' is a null token and must not pass")


def t_financial_invariant():
    r = BAD_SILVER_ROWS[0]
    mismatch = abs(r["net_amount"] - (r["gross_amount"] + r["stamp_duty"]))
    assert mismatch <= FINANCIAL_TOLERANCE, (
        f"financial mismatch {mismatch:.2f} exceeds tolerance {FINANCIAL_TOLERANCE}")


def t_settlement_not_before_transaction():
    r = BAD_SILVER_ROWS[1]
    txn = datetime.strptime(r["transaction_date"], "%Y-%m-%d")
    stl = datetime.strptime(r["settlement_date"], "%Y-%m-%d")
    assert stl >= txn, "settlement_date precedes transaction_date"


def t_gold_excludes_pii():
    leaked = GOLD_FACT_COLUMNS & FORBIDDEN_PII_COLUMNS
    assert not leaked, f"Gold fact leaked PII columns: {sorted(leaked)}"


# --- run every test case ---------------------------------------------
for _name, _fn in [
    ("bronze_reconciliation_invariant", t_bronze_reconciliation_invariant),
    ("no_duplicate_transaction_ids", t_no_duplicate_transaction_ids),
    ("transaction_type_is_valid", t_transaction_type_is_valid),
    ("transaction_status_is_valid", t_transaction_status_is_valid),
    ("folio_number_format", t_folio_number_format),
    ("transaction_date_is_parseable", t_transaction_date_is_parseable),
    ("business_key_is_not_a_null_token", t_business_key_is_not_a_null_token),
    ("financial_invariant", t_financial_invariant),
    ("settlement_not_before_transaction", t_settlement_not_before_transaction),
    ("gold_excludes_pii", t_gold_excludes_pii),
]:
    run_test(_name, _fn)

# --- summary: raise on failure, same contract as RTA_Pipeline_Tests ---
passed = [t for t in TESTS if t[1] == "PASS"]
failed = [t for t in TESTS if t[1] == "FAIL"]
print("\n=== RTA_Failure_Tests SUMMARY (failure demo) ===")
print(f"total: {len(TESTS)} | passed: {len(passed)} | failed: {len(failed)}")
if failed:
    print("\nFailed test cases:")
    for _n, _, _e in failed:
        print(f"  - {_n}: {_e}")
    raise RuntimeError(
        f"{len(failed)} test(s) failed: "
        + "; ".join(f"{n} ({err})" for n, _, err in failed))

# The fixtures above are designed to break the rules: if we ever get
# here the file no longer demonstrates a failure, so fail anyway --
# a run of RTA_Failure_Tests must ALWAYS end in a failure.
raise RuntimeError(
    "RTA_Failure_Tests: all fixture cases unexpectedly passed -- the failure "
    "fixtures no longer violate the pipeline rules; regenerate them before "
    "using this file as a failure demo.")
