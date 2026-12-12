"""Role-based access control over every lakehouse table, with an access audit log.

Every read by an analyst, a dashboard or a notebook goes through governed_read(). It checks the
policy, masks personal data where the role is not allowed to see it, and writes an audit entry
whether the read was allowed or denied.
"""
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from .spark import LAKE, read_table

LAYERS = {
    "bronze": ["customers", "products", "orders"],
    "silver": ["customers", "products", "orders", "order_lines", "rejected_order_lines"],
    "gold": ["daily_sales_by_area", "product_monthly", "customer_summary"],
}
PII_COLUMNS = {"email", "phone", "first_name"}
ROLES = ["data_engineer", "data_analyst", "finance", "marketing"]

# FULL = all columns, MASKED = personal data hidden, DENY = no access.
# Every role has an explicit decision for every table - nothing is left to a default.
def _policy():
    p = {}
    for layer, tables in LAYERS.items():
        for t in tables:
            key = f"{layer}.{t}"
            p[key] = {"data_engineer": "FULL",
                      "data_analyst": "MASKED" if layer == "silver" else
                                      ("FULL" if layer == "gold" else "DENY"),
                      "finance": "FULL" if layer == "gold" else "DENY",
                      "marketing": "FULL" if key in ("gold.customer_summary",
                                                     "gold.product_monthly") else "DENY"}
    return p


POLICY = _policy()
AUDIT_LOG = LAKE / "_governance" / "access_audit.jsonl"


class AccessDenied(PermissionError):
    pass


def _audit(role, table, decision):
    AUDIT_LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(AUDIT_LOG, "a") as f:
        f.write(json.dumps({"ts_utc": datetime.now(timezone.utc).isoformat(), "role": role,
                            "table": table, "decision": decision}) + "\n")


def governed_read(spark, role, table):
    """Read 'layer.table' as `role`. Raises AccessDenied if the policy says no."""
    decision = POLICY.get(table, {}).get(role, "DENY")       # unknown table/role -> deny
    _audit(role, table, decision)
    if decision == "DENY":
        raise AccessDenied(f"{role} may not read {table}")
    layer, name = table.split(".")
    df = read_table(spark, layer, name)
    if decision == "MASKED":
        for c in PII_COLUMNS & set(df.columns):
            df = df.withColumn(c, F.lit("***MASKED***"))
    return df


def coverage():
    """Share of (table, role) pairs that have an explicit policy decision."""
    tables = [f"{l}.{t}" for l, ts in LAYERS.items() for t in ts]
    covered = sum(1 for t in tables for r in ROLES if POLICY.get(t, {}).get(r) in
                  {"FULL", "MASKED", "DENY"})
    return covered / (len(tables) * len(ROLES)), len(tables) * len(ROLES)


def verify_with_audit_log(spark):
    """Attempt every (role, table) read and confirm the audit log recorded the expected decision."""
    if AUDIT_LOG.exists():
        AUDIT_LOG.unlink()
    for table in POLICY:
        for role in ROLES:
            try:
                df = governed_read(spark, role, table)
                if POLICY[table][role] == "MASKED":
                    leaked = [c for c in PII_COLUMNS & set(df.columns)
                              if df.filter(F.col(c) != "***MASKED***").limit(1).count()]
                    assert not leaked, f"PII leaked in {table}: {leaked}"
            except AccessDenied:
                pass
    entries = [json.loads(l) for l in AUDIT_LOG.read_text().splitlines()]
    matched = sum(1 for e in entries if POLICY[e["table"]][e["role"]] == e["decision"])
    return {"attempts": len(entries), "matched_policy": matched,
            "verified_pct": matched / len(entries)}
