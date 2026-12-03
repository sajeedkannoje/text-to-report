#!/usr/bin/env python3
"""
Text-to-Report AI — single-file FastAPI application.
Pipeline: user text -> AI parser -> validated params -> report API -> SQLite -> JSON -> UI
"""

# =============================================================================
# 1. DATASET: schema + seeding
# =============================================================================

import sqlite3
import random
import os
import csv
import io
import re
import json
import difflib
from datetime import date, timedelta
from typing import Optional, List, Dict, Any

import requests as _requests

from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports.db")

REGIONS = ["North", "South", "East", "West"]
PRODUCTS = {
    "Laptop": ("Electronics", 1200),
    "Phone": ("Electronics", 800),
    "Tablet": ("Electronics", 500),
    "Monitor": ("Accessories", 300),
    "Keyboard": ("Accessories", 50),
}
PRODUCT_NAMES = list(PRODUCTS.keys())
CATEGORIES = ["Electronics", "Accessories"]
SALES_REPS = ["Alice", "Bob", "Charlie", "Diana", "Ethan"]
SEGMENTS = ["Enterprise", "SMB", "Consumer"]
CHANNELS = ["Online", "Retail", "Partner"]
SUPPLIERS = ["TechSource", "GlobalParts", "MegaSupply", "PrimeGoods"]

CUSTOMER_NAMES = [
    "Acme Corp", "Globex Corp", "Initech", "Umbrella Inc",
    "Stark Industries", "Wayne Enterprises", "Soylent Corp",
    "Cyberdyne Systems", "Massive Dynamic", "Hooli",
    "Pied Piper", "Aviato"
]


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS customers (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            segment TEXT NOT NULL,
            region TEXT NOT NULL
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inventory (
            product TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            stock INTEGER NOT NULL,
            reorder_level INTEGER NOT NULL,
            supplier TEXT NOT NULL
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sales (
            id INTEGER PRIMARY KEY,
            date TEXT NOT NULL,
            region TEXT NOT NULL,
            product TEXT NOT NULL,
            category TEXT NOT NULL,
            sales_rep TEXT NOT NULL,
            customer_id INTEGER NOT NULL,
            channel TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            unit_price REAL NOT NULL,
            revenue REAL NOT NULL,
            FOREIGN KEY (customer_id) REFERENCES customers(id)
        )
    """)
    conn.commit()

    # Seed only when sales is empty
    row = cur.execute("SELECT COUNT(*) FROM sales").fetchone()
    if row[0] == 0:
        _seed_data(conn)
    conn.close()


def _seed_data(conn: sqlite3.Connection):
    random.seed(42)
    cur = conn.cursor()
    today = date.today()

    # Customers
    for i, name in enumerate(CUSTOMER_NAMES, 1):
        segment = random.choice(SEGMENTS)
        region = random.choice(REGIONS)
        cur.execute("INSERT INTO customers (id, name, segment, region) VALUES (?, ?, ?, ?)",
                    (i, name, segment, region))

    # Inventory
    for product, (category, base_price) in PRODUCTS.items():
        stock = random.randint(0, 400)
        reorder_level = random.randint(50, 150)
        supplier = random.choice(SUPPLIERS)
        cur.execute("INSERT INTO inventory (product, category, stock, reorder_level, supplier) VALUES (?, ?, ?, ?, ?)",
                    (product, category, stock, reorder_level, supplier))

    # Sales (600 rows over last 365 days)
    for i in range(1, 601):
        days_ago = random.randint(0, 364)
        sale_date = today - timedelta(days=days_ago)
        region = random.choice(REGIONS)
        product = random.choice(PRODUCT_NAMES)
        category = PRODUCTS[product][0]
        base_price = PRODUCTS[product][1]
        # Jitter ±10%
        unit_price = round(base_price * random.uniform(0.9, 1.1), 2)
        sales_rep = random.choice(SALES_REPS)
        customer_id = random.randint(1, 12)
        channel = random.choice(CHANNELS)
        quantity = random.randint(1, 20)
        revenue = round(quantity * unit_price, 2)
        cur.execute("""
            INSERT INTO sales (id, date, region, product, category, sales_rep, customer_id, channel, quantity, unit_price, revenue)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (i, sale_date.isoformat(), region, product, category, sales_rep, customer_id, channel, quantity, unit_price, revenue))

    conn.commit()


# =============================================================================
# 2. REPORT ENGINE / API LAYER
# =============================================================================

METRICS = {
    "revenue": "SUM(s.revenue)",
    "quantity": "SUM(s.quantity)",
    "orders": "COUNT(*)",
    "avg_price": "AVG(s.unit_price)",
    "stock": "SUM(i.stock)",
}

GROUP_FIELDS = {
    "region": ("s.region", False, False),
    "product": ("s.product", False, False),
    "category": ("s.category", False, False),
    "sales_rep": ("s.sales_rep", False, False),
    "channel": ("s.channel", False, False),
    "month": ("substr(s.date,1,7)", False, False),
    "segment": ("c.segment", True, False),
    "customer": ("c.name", True, False),
    "supplier": ("i.supplier", False, True),
}

FILTERS = {
    "region": ("s.region", False, False),
    "product": ("s.product", False, False),
    "category": ("s.category", False, False),
    "sales_rep": ("s.sales_rep", False, False),
    "channel": ("s.channel", False, False),
    "segment": ("c.segment", True, False),
    "supplier": ("i.supplier", False, True),
}

PERIOD_MAP = {
    "today": 0,
    "week": 7,
    "month": 30,
    "quarter": 90,
    "year": 365,
    "all": None,
}


def generate_report(
    metric: str = "revenue",
    group_by: str = "region",
    period: str = "year",
    filters: Optional[Dict[str, str]] = None,
    order: str = "desc",
    limit: int = 10,
) -> Dict[str, Any]:
    """Generate a report from the sales data with SQL-injection-safe queries."""
    if filters is None:
        filters = {}

    # Validate / fallback
    if metric not in METRICS:
        metric = "revenue"
    if group_by not in GROUP_FIELDS:
        group_by = "region"
    if period not in PERIOD_MAP:
        period = "year"
    if order not in ("asc", "desc"):
        order = "desc"

    # Clamp limit
    try:
        limit = int(limit)
    except (ValueError, TypeError):
        limit = 10
    if limit < 1 or limit > 50:
        limit = 10

    # Determine needed joins
    needs_customers = False
    needs_inventory = False

    _, gb_cust, gb_inv = GROUP_FIELDS[group_by]
    if gb_cust:
        needs_customers = True
    if gb_inv:
        needs_inventory = True
    if metric == "stock":
        needs_inventory = True

    # Check filters for join needs
    active_filters = {}
    for key, val in filters.items():
        if key in FILTERS and val is not None and val != "":
            active_filters[key] = val
            _, f_cust, f_inv = FILTERS[key]
            if f_cust:
                needs_customers = True
            if f_inv:
                needs_inventory = True

    # Build SQL
    metric_expr = METRICS[metric]
    group_expr, _, _ = GROUP_FIELDS[group_by]

    joins = []
    if needs_customers:
        joins.append("LEFT JOIN customers c ON s.customer_id = c.id")
    if needs_inventory:
        joins.append("LEFT JOIN inventory i ON s.product = i.product")

    where_clauses = []
    params = []

    # Period filter
    days_back = PERIOD_MAP.get(period)
    if days_back is not None:
        cutoff = (date.today() - timedelta(days=days_back)).isoformat()
        where_clauses.append("s.date >= ?")
        params.append(cutoff)

    # Active filters
    for key, val in active_filters.items():
        col_expr, _, _ = FILTERS[key]
        where_clauses.append(f"{col_expr} = ?")
        params.append(val)

    where_sql = ""
    if where_clauses:
        where_sql = "WHERE " + " AND ".join(where_clauses)

    join_sql = " ".join(joins)

    # Total (sum of the metric across all matching rows, ignoring group_by)
    total_sql = f"SELECT {metric_expr} FROM sales s {join_sql} {where_sql}"
    conn = get_db()
    total_row = conn.execute(total_sql, params).fetchone()
    total = total_row[0] if total_row[0] is not None else 0.0
    if isinstance(total, float):
        total = round(total, 2)

    # Grouped data
    order_dir = "DESC" if order == "desc" else "ASC"
    data_sql = f"""
        SELECT {group_expr} AS label, {metric_expr} AS value, COUNT(*) AS records
        FROM sales s
        {join_sql}
        {where_sql}
        GROUP BY {group_expr}
        ORDER BY value {order_dir}
        LIMIT ?
    """
    data_params = params + [limit]
    rows = conn.execute(data_sql, data_params).fetchall()
    conn.close()

    data = []
    for row in rows:
        val = row["value"]
        if val is not None and isinstance(val, float):
            val = round(val, 2)
        data.append({
            "label": row["label"],
            "value": val if val is not None else 0,
            "records": row["records"],
        })

    return {
        "query": {
            "metric": metric,
            "group_by": group_by,
            "period": period,
            "filters": active_filters,
            "joins": [j.split("JOIN ")[1].split(" ")[0] for j in joins],
        },
        "total": total,
        "count": len(data),
        "data": data,
    }


# =============================================================================
# 3. LIGHTWEIGHT RULE-BASED AI PARSER
# =============================================================================

METRIC_SYNONYMS = {
    "revenue": ["revenue", "sales", "income", "money", "earnings", "turnover", "income"],
    "quantity": ["quantity", "units", "volume", "qty", "amount"],
    "orders": ["orders", "order count", "transactions", "deals"],
    "avg_price": ["average price", "avg price", "mean price", "price average"],
    "stock": ["stock", "inventory", "stock level", "stock levels"],
}

GROUP_SYNONYMS = {
    "region": ["region", "area", "territory", "location"],
    "product": ["product", "item", "items", "goods"],
    "category": ["category", "type", "kind"],
    "sales_rep": ["rep", "salesperson", "agent", "seller", "sales rep", "representative", "salesrep"],
    "channel": ["channel", "source", "venue"],
    "month": ["trend", "over time", "timeline", "monthly", "by month", "month by month", "monthly trend", "time"],
    "segment": ["segment", "customer segment", "market segment"],
    "customer": ["customer", "client", "buyer", "account"],
    "supplier": ["supplier", "vendor", "provider"],
}

PERIOD_SYNONYMS = {
    "today": ["today", "daily"],
    "week": ["week", "weekly", "last week", "this week", "past week"],
    "month": ["month", "monthly", "last month", "this month", "past month"],
    "quarter": ["quarter", "quarterly", "last quarter", "this quarter", "past quarter"],
    "year": ["year", "yearly", "annual", "last year", "this year", "past year", "annually"],
    "all": ["all time", "all-time", "ever", "all", "history", "all history", "all data", "everything"],
}


def _find_synonym(text: str, synonym_dict: Dict[str, List[str]]) -> tuple:
    """Score each canonical key by summing word counts of matched phrases."""
    text_lower = text.lower()
    best_key = None
    best_score = 0

    for key, phrases in synonym_dict.items():
        score = 0
        for phrase in phrases:
            if phrase in text_lower:
                # Score by word count of the matched phrase (multi-word > single word)
                score += len(phrase.split())
        if score > best_score:
            best_score = score
            best_key = key

    return (best_key, best_score)


def _find_entity(text: str, dimension: str, values: List[str]) -> Optional[str]:
    """Exact case-insensitive substring match first, then fuzzy match."""
    text_lower = text.lower()

    # Exact substring match
    for val in values:
        if val.lower() in text_lower:
            return val

    # Fuzzy match per word
    words = re.findall(r'\w+', text)
    for word in words:
        matches = difflib.get_close_matches(word, [v.lower() for v in values], n=1, cutoff=0.85)
        if matches:
            idx = [v.lower() for v in values].index(matches[0])
            return values[idx]

    return None


def parse_query(text: str) -> Dict[str, Any]:
    """Parse natural language query into structured parameters using rules."""
    text_lower = text.lower()

    # Metric
    metric, metric_score = _find_synonym(text, METRIC_SYNONYMS)
    if metric is None:
        metric = "revenue"
        metric_score = 0

    # Group by
    group_by, group_score = _find_synonym(text, GROUP_SYNONYMS)
    if group_by is None:
        group_by = "region"
        group_score = 0

    # Period
    period, _ = _find_synonym(text, PERIOD_SYNONYMS)
    if period is None:
        period = "year"

    # Filters - entity extraction
    filters = {}
    region_val = _find_entity(text, "region", REGIONS)
    if region_val:
        filters["region"] = region_val
    product_val = _find_entity(text, "product", PRODUCT_NAMES)
    if product_val:
        filters["product"] = product_val
    category_val = _find_entity(text, "category", CATEGORIES)
    if category_val:
        filters["category"] = category_val
    rep_val = _find_entity(text, "sales_rep", SALES_REPS)
    if rep_val:
        filters["sales_rep"] = rep_val
    channel_val = _find_entity(text, "channel", CHANNELS)
    if channel_val:
        filters["channel"] = channel_val
    segment_val = _find_entity(text, "segment", SEGMENTS)
    if segment_val:
        filters["segment"] = segment_val
    supplier_val = _find_entity(text, "supplier", SUPPLIERS)
    if supplier_val:
        filters["supplier"] = supplier_val

    # Limit extraction
    limit = 10
    limit_match = re.search(r'\b(?:top|best|first|bottom|worst|last)\s+(\d+)\b', text_lower)
    if limit_match:
        limit = int(limit_match.group(1))
    else:
        limit_match2 = re.search(r'(\d+)\s+(?:products|regions|reps|customers|items|suppliers)', text_lower)
        if limit_match2:
            limit = int(limit_match2.group(1))

    # Order
    order = "desc"
    if re.search(r'\b(?:least|lowest|bottom|worst|ascending)\b', text_lower):
        order = "asc"
    # "bottom/worst N" also implies asc
    if re.search(r'\b(?:bottom|worst)\s+\d+\b', text_lower):
        order = "asc"

    # Smart default: if filtered to single value and group_by == that field, switch
    if len(filters) == 1:
        fkey = list(filters.keys())[0]
        if group_by == fkey:
            group_by = "product" if fkey == "region" else "region"

    # Confidence
    confidence = min(1.0, (metric_score + group_score) / 4 + 0.2)
    confidence = round(confidence, 2)

    return {
        "metric": metric,
        "group_by": group_by,
        "period": period,
        "filters": filters,
        "order": order,
        "limit": limit,
        "confidence": confidence,
    }


def explain(params: Dict[str, Any]) -> str:
    """Human-readable explanation of parsed parameters."""
    metric = params["metric"]
    group_by = params["group_by"]
    period = params["period"]
    filters = params.get("filters", {})
    order = params.get("order", "desc")
    limit = params.get("limit", 10)

    parts = [f"Showing **{metric}** grouped by **{group_by}** for the **{period}**"]

    if filters:
        filter_strs = [f"{k}={v}" for k, v in filters.items()]
        parts.append(f"filtered by {', '.join(filter_strs)}")

    ord_text = "ascending" if order == "asc" else "descending"
    parts.append(f"ordered {ord_text}, top {limit}")

    return " ".join(parts)


# =============================================================================
# 4. OPTIONAL LOCAL LLM FALLBACK (Ollama)
# =============================================================================

OLLAMA_URL = "http://localhost:11434"
OLLAMA_MODEL = "llama3.2:1b"


def llm_available() -> bool:
    """Check if Ollama is reachable."""
    try:
        resp = _requests.get(f"{OLLAMA_URL}/api/tags", timeout=1.5)
        return resp.status_code == 200
    except Exception:
        return False


def parse_with_llm(text: str) -> Optional[Dict[str, Any]]:
    """Use Ollama to parse the query. Returns None on any failure."""
    try:
        prompt = f"""Parse the following business query into structured JSON parameters.
Allowed keys and values:
- metric: one of {list(METRICS.keys())}
- group_by: one of {list(GROUP_FIELDS.keys())}
- period: one of {list(PERIOD_MAP.keys())}
- order: "asc" or "desc"
- limit: integer 1-50
- filters: object with keys from {list(FILTERS.keys())} and values that are specific dimension values

Example:
Input: "top 3 products by revenue this month"
Output: {{"metric": "revenue", "group_by": "product", "period": "month", "order": "desc", "limit": 3, "filters": {{}}}}

Input: "{text}"
Output:"""

        resp = _requests.post(
            f"{OLLAMA_URL}/api/generate",
            json={
                "model": OLLAMA_MODEL,
                "prompt": prompt,
                "stream": False,
                "format": "json",
                "options": {"temperature": 0},
            },
            timeout=20,
        )
        if resp.status_code != 200:
            return None

        result = json.loads(resp.json().get("response", "{}"))
        return _sanitize(result)
    except Exception:
        return None


def _sanitize(p: Dict[str, Any]) -> Dict[str, Any]:
    """Clamp model output to whitelists."""
    result = {}
    result["metric"] = p.get("metric", "revenue") if p.get("metric") in METRICS else "revenue"
    result["group_by"] = p.get("group_by", "region") if p.get("group_by") in GROUP_FIELDS else "region"
    result["period"] = p.get("period", "year") if p.get("period") in PERIOD_MAP else "year"
    result["order"] = "asc" if p.get("order") == "asc" else "desc"

    try:
        lim = int(p.get("limit", 10))
        result["limit"] = max(1, min(50, lim))
    except (ValueError, TypeError):
        result["limit"] = 10

    # Filters: only known keys with non-empty values
    raw_filters = p.get("filters", {})
    if isinstance(raw_filters, dict):
        clean_filters = {}
        for k, v in raw_filters.items():
            if k in FILTERS and v and isinstance(v, str):
                clean_filters[k] = v
        result["filters"] = clean_filters
    else:
        result["filters"] = {}

    return result


def parse_intent(text: str, force_llm: bool = False) -> Dict[str, Any]:
    """Route: rules first, escalate to LLM only when confidence < 0.5 and Ollama available."""
    if force_llm and llm_available():
        llm_result = parse_with_llm(text)
        if llm_result is not None:
            llm_result["confidence"] = 0.9
            return {"params": llm_result, "engine": "llm"}
        # LLM failed, fall back to rules
        params = parse_query(text)
        return {"params": params, "engine": "rules"}

    params = parse_query(text)

    if params["confidence"] < 0.5 and llm_available():
        llm_result = parse_with_llm(text)
        if llm_result is not None:
            llm_result["confidence"] = 0.9
            return {"params": llm_result, "engine": "llm"}

    return {"params": params, "engine": "rules"}


# =============================================================================
# 5. FASTAPI APP + ENDPOINTS
# =============================================================================

app = FastAPI(title="Text-to-Report AI", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize DB at import time
init_db()


class AskRequest(BaseModel):
    text: str
    force_llm: bool = False


class ExportRequest(BaseModel):
    text: str


@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(content=FRONTEND_HTML)


@app.post("/api/ask")
async def ask(req: AskRequest):
    result = parse_intent(req.text, force_llm=req.force_llm)
    params = result["params"]
    explanation = explain(params)

    report = generate_report(
        metric=params["metric"],
        group_by=params["group_by"],
        period=params["period"],
        filters=params.get("filters", {}),
        order=params.get("order", "desc"),
        limit=params.get("limit", 10),
    )

    return {
        "understood_as": explanation,
        "parsed_params": params,
        "ai": {
            "engine": result["engine"],
            "confidence": params.get("confidence", 0.5),
        },
        "report": report,
    }


@app.get("/api/report")
async def report(
    metric: str = Query("revenue"),
    group_by: str = Query("region"),
    period: str = Query("year"),
    order: str = Query("desc"),
    limit: int = Query(10, ge=1, le=50),
    region: Optional[str] = Query(None),
    product: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    sales_rep: Optional[str] = Query(None),
    channel: Optional[str] = Query(None),
    segment: Optional[str] = Query(None),
    supplier: Optional[str] = Query(None),
):
    filters = {}
    for key, val in [("region", region), ("product", product), ("category", category),
                     ("sales_rep", sales_rep), ("channel", channel),
                     ("segment", segment), ("supplier", supplier)]:
        if val is not None:
            filters[key] = val

    return generate_report(
        metric=metric,
        group_by=group_by,
        period=period,
        filters=filters,
        order=order,
        limit=limit,
    )


@app.post("/api/export")
async def export_csv(req: ExportRequest):
    result = parse_intent(req.text)
    params = result["params"]

    report_data = generate_report(
        metric=params["metric"],
        group_by=params["group_by"],
        period=params["period"],
        filters=params.get("filters", {}),
        order=params.get("order", "desc"),
        limit=params.get("limit", 10),
    )

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["label", "value", "records"])
    for row in report_data["data"]:
        writer.writerow([row["label"], row["value"], row["records"]])

    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=report.csv"},
    )


@app.get("/api/inventory")
async def inventory(low_stock: Optional[bool] = Query(None)):
    conn = get_db()
    sql = """
        SELECT product, category, stock, reorder_level, supplier,
               CASE WHEN stock < reorder_level THEN 1 ELSE 0 END AS low_stock
        FROM inventory
        ORDER BY stock ASC
    """
    rows = conn.execute(sql).fetchall()
    conn.close()

    result = [dict(r) for r in rows]
    if low_stock is True:
        result = [r for r in result if r["low_stock"] == 1]
    elif low_stock is False:
        result = [r for r in result if r["low_stock"] == 0]

    return result


@app.get("/api/meta")
async def meta():
    conn = get_db()
    customers = [r[0] for r in conn.execute("SELECT name FROM customers").fetchall()]
    conn.close()

    return {
        "metrics": list(METRICS.keys()),
        "group_by": list(GROUP_FIELDS.keys()),
        "periods": list(PERIOD_MAP.keys()),
        "regions": REGIONS,
        "products": PRODUCT_NAMES,
        "categories": CATEGORIES,
        "sales_reps": SALES_REPS,
        "channels": CHANNELS,
        "segments": SEGMENTS,
        "suppliers": SUPPLIERS,
        "customers": customers,
    }


@app.get("/api/status")
async def status():
    return {
        "llm_available": llm_available(),
        "model": OLLAMA_MODEL,
        "db": DB_PATH,
    }


# =============================================================================
# 6. EMBEDDED FRONTEND HTML
# =============================================================================

FRONTEND_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Text-to-Report AI</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
* { box-sizing: border-box; margin: 0; padding: 0; }
body { background: #0f172a; color: #e2e8f0; font-family: system-ui, -apple-system, sans-serif; padding: 20px; }
.container { max-width: 1000px; margin: 0 auto; }
h1 { font-size: 1.8rem; margin-bottom: 4px; color: #f8fafc; }
.subtitle { color: #94a3b8; margin-bottom: 16px; font-size: 0.95rem; }
.status-line { display: flex; align-items: center; gap: 8px; margin-bottom: 20px; font-size: 0.85rem; color: #94a3b8; }
.status-dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; }
.status-dot.green { background: #22c55e; }
.status-dot.grey { background: #64748b; }
.panel { background: #1e293b; border-radius: 12px; padding: 20px; margin-bottom: 16px; }
.input-row { display: flex; gap: 10px; margin-bottom: 12px; }
.input-row input { flex: 1; padding: 12px 16px; border-radius: 8px; border: 1px solid #334155; background: #0f172a; color: #f8fafc; font-size: 1rem; outline: none; }
.input-row input:focus { border-color: #6366f1; }
.input-row button { padding: 12px 24px; border-radius: 8px; border: none; background: #6366f1; color: white; font-size: 1rem; cursor: pointer; font-weight: 600; }
.input-row button:hover { background: #4f46e5; }
.controls { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; margin-bottom: 16px; }
.controls label { display: flex; align-items: center; gap: 6px; font-size: 0.85rem; color: #94a3b8; cursor: pointer; }
.controls select { padding: 6px 10px; border-radius: 6px; border: 1px solid #334155; background: #0f172a; color: #e2e8f0; font-size: 0.85rem; }
.controls button { padding: 6px 14px; border-radius: 6px; border: 1px solid #334155; background: #1e293b; color: #e2e8f0; font-size: 0.85rem; cursor: pointer; }
.controls button:hover { border-color: #6366f1; }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }
.chip { padding: 6px 14px; border-radius: 20px; background: #1e293b; border: 1px solid #334155; color: #cbd5e1; font-size: 0.8rem; cursor: pointer; transition: all 0.2s; }
.chip:hover { border-color: #6366f1; color: #f8fafc; background: #334155; }
.understood { font-size: 0.95rem; line-height: 1.6; color: #cbd5e1; }
.understood b { color: #a5b4fc; }
.badge { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 0.75rem; margin-left: 8px; }
.badge-rules { background: #1e3a5f; color: #60a5fa; }
.badge-llm { background: #3b1e5f; color: #c084fc; }
.stat-cards { display: flex; flex-wrap: wrap; gap: 12px; margin: 16px 0; }
.stat-card { flex: 1; min-width: 120px; background: #0f172a; border-radius: 8px; padding: 14px; text-align: center; }
.stat-card .label { font-size: 0.75rem; color: #64748b; text-transform: uppercase; letter-spacing: 0.5px; }
.stat-card .value { font-size: 1.4rem; font-weight: 700; color: #f8fafc; margin-top: 4px; }
.chart-wrapper { height: 320px; margin: 16px 0; position: relative; }
table { width: 100%; border-collapse: collapse; font-size: 0.85rem; }
th { text-align: left; padding: 10px 12px; border-bottom: 2px solid #334155; color: #94a3b8; font-weight: 600; }
td { padding: 8px 12px; border-bottom: 1px solid #1e293b; }
tr:hover td { background: #1a2332; }
.params-line { font-family: monospace; font-size: 0.75rem; color: #64748b; margin-top: 12px; padding: 8px; background: #0f172a; border-radius: 6px; overflow-x: auto; }
.empty-state { text-align: center; padding: 40px; color: #64748b; }
#results { display: none; }
@media print {
    body { background: white; color: black; }
    .panel { background: white; border: 1px solid #ddd; }
    .input-row, .controls, .chips, .status-line { display: none !important; }
    .stat-card { border: 1px solid #ddd; }
    .stat-card .value { color: black; }
    th { color: black; }
    td { color: black; }
}
</style>
</head>
<body>
<div class="container">
    <h1>📊 Text-to-Report AI</h1>
    <p class="subtitle">Ask questions about your business data in plain English</p>
    <div class="status-line">
        <span class="status-dot" id="statusDot"></span>
        <span id="statusText">Checking...</span>
    </div>

    <div class="input-row">
        <input type="text" id="queryInput" placeholder="e.g. top 3 products by revenue this month" />
        <button onclick="runQuery()">Generate</button>
    </div>

    <div class="controls">
        <label><input type="checkbox" id="forceLlm" /> Force LLM</label>
        <label>Chart:
            <select id="chartType" onchange="redraw()">
                <option value="auto">Auto</option>
                <option value="bar">Bar</option>
                <option value="line">Line</option>
                <option value="pie">Pie</option>
                <option value="doughnut">Doughnut</option>
            </select>
        </label>
        <button onclick="downloadCSV()">📥 Download CSV</button>
        <button onclick="window.print()">🖨️ Print / PDF</button>
    </div>

    <div class="chips" id="chips"></div>

    <div id="results">
        <div class="panel">
            <div class="understood" id="understood"></div>
            <div class="stat-cards" id="statCards"></div>
        </div>
        <div class="panel">
            <div class="chart-wrapper"><canvas id="chart"></canvas></div>
            <div id="emptyHint" class="empty-state" style="display:none;">No data found. Try widening the time period or removing filters.</div>
        </div>
        <div class="panel">
            <table id="dataTable"><thead><tr><th>Label</th><th>Value</th><th>Records</th></tr></thead><tbody></tbody></table>
            <div class="params-line" id="paramsLine"></div>
        </div>
    </div>
</div>

<script>
const EXAMPLES = [
    "top 3 products by revenue this month",
    "revenue by customer segment this year",
    "which supplier has most stock",
    "orders by channel",
    "monthly revenue trend",
    "worst performing products this quarter",
    "top 5 customers by revenue",
    "laptop sales in the North region"
];

let chartInstance = null;
let lastReport = null;
let lastText = "";

// Init chips
const chipsEl = document.getElementById('chips');
EXAMPLES.forEach(ex => {
    const chip = document.createElement('span');
    chip.className = 'chip';
    chip.textContent = ex;
    chip.onclick = () => { document.getElementById('queryInput').value = ex; runQuery(); };
    chipsEl.appendChild(chip);
});

// Enter key
document.getElementById('queryInput').addEventListener('keydown', e => {
    if (e.key === 'Enter') runQuery();
});

// Status check
fetch('/api/status').then(r => r.json()).then(s => {
    const dot = document.getElementById('statusDot');
    const txt = document.getElementById('statusText');
    if (s.llm_available) {
        dot.className = 'status-dot green';
        txt.textContent = 'LLM available (' + s.model + ')';
    } else {
        dot.className = 'status-dot grey';
        txt.textContent = 'Rules-only engine (Ollama not detected)';
    }
}).catch(() => {
    document.getElementById('statusDot').className = 'status-dot grey';
    document.getElementById('statusText').textContent = 'Status unknown';
});

async function runQuery() {
    const text = document.getElementById('queryInput').value.trim();
    if (!text) return;
    lastText = text;
    const forceLlm = document.getElementById('forceLlm').checked;

    try {
        const resp = await fetch('/api/ask', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({text, force_llm: forceLlm})
        });
        const data = await resp.json();
        lastReport = data.report;
        renderResults(data);
    } catch(e) {
        alert('Error: ' + e.message);
    }
}

function renderResults(data) {
    document.getElementById('results').style.display = 'block';

    // Understood
    let html = data.understood_as.replace(/\*\*(.*?)\*\*/g, '<b>$1</b>');
    const badge = data.ai.engine === 'llm'
        ? '<span class="badge badge-llm">LLM · ' + data.ai.confidence + '</span>'
        : '<span class="badge badge-rules">Rules · ' + data.ai.confidence + '</span>';
    document.getElementById('understood').innerHTML = html + badge;

    // Stat cards
    const r = data.report;
    const joins = r.query.joins.length > 0 ? r.query.joins.join(', ') : 'none';
    document.getElementById('statCards').innerHTML = `
        <div class="stat-card"><div class="label">Total</div><div class="value">${formatNum(r.total)}</div></div>
        <div class="stat-card"><div class="label">Groups</div><div class="value">${r.count}</div></div>
        <div class="stat-card"><div class="label">Metric</div><div class="value">${r.query.metric}</div></div>
        <div class="stat-card"><div class="label">Joins</div><div class="value">${joins}</div></div>
    `;

    // Table
    const tbody = document.querySelector('#dataTable tbody');
    tbody.innerHTML = '';
    r.data.forEach(row => {
        const tr = document.createElement('tr');
        tr.innerHTML = `<td>${row.label}</td><td>${formatNum(row.value)}</td><td>${row.records}</td>`;
        tbody.appendChild(tr);
    });

    // Params line
    document.getElementById('paramsLine').textContent = JSON.stringify(r.query);

    // Empty state
    if (r.count === 0) {
        document.querySelector('.chart-wrapper').style.display = 'none';
        document.getElementById('emptyHint').style.display = 'block';
        document.getElementById('dataTable').style.display = 'none';
        document.getElementById('paramsLine').style.display = 'none';
    } else {
        document.querySelector('.chart-wrapper').style.display = 'block';
        document.getElementById('emptyHint').style.display = 'none';
        document.getElementById('dataTable').style.display = 'table';
        document.getElementById('paramsLine').style.display = 'block';
        redraw();
    }
}

function redraw() {
    if (!lastReport || lastReport.count === 0) return;
    const r = lastReport;
    const labels = r.data.map(d => d.label);
    const values = r.data.map(d => d.value);

    // Determine chart type
    let type = document.getElementById('chartType').value;
    if (type === 'auto') {
        if (r.query.group_by === 'month') type = 'line';
        else if (r.count <= 5) type = 'doughnut';
        else type = 'bar';
    }

    if (chartInstance) chartInstance.destroy();

    const colors = ['#6366f1','#8b5cf6','#a78bfa','#c4b5fd','#818cf8','#60a5fa','#34d399','#fbbf24','#f87171','#fb923c','#a3e635','#2dd4bf'];

    const config = {
        type: type,
        data: {
            labels: labels,
            datasets: [{
                label: r.query.metric,
                data: values,
                backgroundColor: type === 'line' ? 'rgba(99,102,241,0.2)' : colors.slice(0, labels.length),
                borderColor: type === 'line' ? '#6366f1' : colors.slice(0, labels.length),
                borderWidth: 2,
                fill: type === 'line',
                tension: 0.3,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: { legend: { display: type !== 'bar' && type !== 'line' } },
            scales: (type === 'pie' || type === 'doughnut') ? {} : {
                y: { beginAtZero: true, ticks: { color: '#94a3b8' }, grid: { color: '#1e293b' } },
                x: { ticks: { color: '#94a3b8' }, grid: { color: '#1e293b' } }
            }
        }
    };

    chartInstance = new Chart(document.getElementById('chart'), config);
}

function formatNum(n) {
    if (typeof n !== 'number') return n;
    if (n >= 1000000) return (n/1000000).toFixed(1) + 'M';
    if (n >= 1000) return (n/1000).toFixed(1) + 'K';
    return n.toLocaleString(undefined, {maximumFractionDigits: 2});
}

async function downloadCSV() {
    if (!lastText) return;
    try {
        const resp = await fetch('/api/export', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({text: lastText})
        });
        const blob = await resp.blob();
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = 'report.csv';
        a.click();
        URL.revokeObjectURL(url);
    } catch(e) {
        alert('Export error: ' + e.message);
    }
}
</script>
</body>
</html>"""


# =============================================================================
# 7. ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    import uvicorn
    llm_up = llm_available()
    print(f"\n🚀 Text-to-Report AI")
    print(f"   UI:    http://localhost:8000")
    print(f"   Docs:  http://localhost:8000/docs")
    print(f"   LLM:   {'available (Ollama)' if llm_up else 'not available (rules-only)'}")
    print()
    uvicorn.run(app, host="0.0.0.0", port=8000)
