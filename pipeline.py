#!/usr/bin/env python3
"""
pipeline.py — Automated scrape-to-WooCommerce pipeline
=======================================================
Single script replacing all previous .py files in this folder.

Steps:
  1. Scrape all products from sev-stromerzeuger.com (Shopify products.json API)
  2. Scrape filter/sidebar attributes by paginating every filter × value combo
  3. Transform → WooCommerce payload format
  4. Inject attributes, categories, and normalize brands
  5. Clean / deduplicate → plugin_products.json
  6. Push JSON to WordPress via REST API (POST /wp-json/wcps/v1/push-json)

Scheduling:
  Linux / Mac  →  crontab -e
                  0 2 * * * cd /path/to/projectdataimport && python3 pipeline.py >> pipeline.log 2>&1

  Windows      →  Task Scheduler
                  Program: python  Arguments: "C:\...\pipeline.py"  Start in: C:\...\projectdataimport
                  Trigger: Daily at 02:00

Requirements:
  pip install requests tqdm
"""

import json
import os
import re
import sys
import time
import logging
import urllib.parse
import urllib.request
from pathlib import Path
from collections import defaultdict

import requests
from tqdm import tqdm

# ─────────────────────────────────────────────────────────────────────────────
#  CONFIG
#
#  When running locally: edit WP_URL / WP_API_KEY directly below.
#  When running on GitHub Actions: set repository secrets WP_URL and WP_API_KEY
#  — the os.getenv() calls read those automatically; no hardcoded secrets needed.
# ─────────────────────────────────────────────────────────────────────────────

SHOPIFY_URL   = "https://sev-stromerzeuger.com"   # source shop (do not change)

# WordPress target — set here for local runs, or via environment variable for CI
WP_URL        = os.getenv("WP_URL", "http://scap.local")
WP_API_KEY    = os.getenv("WP_API_KEY", "")   # WP → Product Sync → Settings → Generate Key

# Set LOCAL_ONLY=true env var (or True below) to skip the REST push
LOCAL_ONLY    = os.getenv("LOCAL_ONLY", "false").lower() == "true"

# How long to wait between HTTP requests (seconds). 1.2s = ~50 req/min, polite.
DELAY         = 1.2

# Shopify page size (max 250)
PAGE_LIMIT    = 250

# Files written during the pipeline (relative to this script's folder)
HERE              = Path(__file__).parent
RAW_JSON          = HERE / "shopify_products_raw.json"
ATTR_CACHE        = HERE / "scraped_attributes.json"
OUTPUT_JSON       = HERE / "plugin_products.json"
LOG_FILE          = HERE / "pipeline.log"

# ─────────────────────────────────────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; WooImporter/2.0; +github.com)"}

# ─────────────────────────────────────────────────────────────────────────────
#  FILTER DEFINITIONS
#  Every filter shown in the Shopify sidebar.
#  pipeline scrapes handle lists for each param × value combo.
# ─────────────────────────────────────────────────────────────────────────────

FILTERS = [
    {
        "param":  "filter.p.m.global.lieferzeit",
        "slug":   "pa_lieferzeit",
        "label":  "Lieferzeit",
        "values": [
            "ca. 3 Tage", "ca. 6 Tage", "ca. 10 Tage", "ca. 2 Wochen",
            "ca. 4 Wochen", "ca. 6 Wochen", "ca. 8 Wochen", "ca. 10 Wochen",
            "ca. 12 Wochen", "ca. 14 Wochen", "ca. 16 Wochen", "ca. 20 Wochen",
            "ca. 6 Monate", "mehr als 6 Monate", "mehr als 12 Monate", "Auf Anfrage",
        ],
    },
    {
        "param":  "filter.p.m.global.kraftstoff",
        "slug":   "pa_kraftstoff",
        "label":  "Kraftstoff",
        "values": ["Diesel", "Benzin", "Gas", "Dual Fuel (Benzin + Gas)", "ohne Motor"],
    },
    {
        "param":  "filter.p.m.global.abgasnorm",
        "slug":   "pa_abgasnorm",
        "label":  "Abgasnorm",
        "values": ["ohne", "Stage 2", "Stage 3A", "Stage 5"],
    },
    {
        "param":  "filter.p.m.global.ausfuhrung-phasen",
        "slug":   "pa_phasen",
        "label":  "Ausführung Phasen",
        "values": ["einphasig", "dreiphasig"],
    },
    {
        "param":  "filter.p.m.global.leistungsklasse",
        "slug":   "pa_leistungsklasse",
        "label":  "Leistungsklasse",
        "values": ["bis 3 kVA", "3 - 6 kVA", "6- 12 kVA", "12 - 30 kVA", "30 - 100 kVA", "> 100 kVA"],
    },
    {
        "param":  "filter.p.m.global.startsystem",
        "slug":   "pa_startsystem",
        "label":  "Startsystem",
        "values": ["Elektrostart", "Seilzugstart", "Elektro- und Seilzugstart"],
    },
    {
        "param":  "filter.p.m.global.motorhersteller",
        "slug":   "pa_motorhersteller",
        "label":  "Motorhersteller",
        "values": [
            "Honda", "Yanmar", "Kohler", "Hatz", "Lombardini", "Mahindra",
            "YTO", "Deutz", "Yamaha", "Iveco", "FPT", "Scania",
            "Briggs & Stratton", "Endress", "Pramac", "Champion", "Generac",
            "Mitsubishi", "Baudouin", "Perkins", "Volvo", "Ford", "Doosan",
            "John Deere", "KUBOTA", "PSI", "andere",
        ],
    },
    {
        "param":  "filter.p.m.global.spannungsregelung",
        "slug":   "pa_spannungsregelung",
        "label":  "Spannungsregelung",
        "values": ["AVR", "Inverter", "Compound", "Duplex", "Kondensator", "ohne"],
    },
    {
        "param":  "filter.p.m.global.batterienennkapazitat-kwh",
        "slug":   "pa_batteriekapazitaet",
        "label":  "Batterienennkapazität kWh",
        "values": [
            "1.075", "1.44", "1.99", "2.0", "2.048", "2.15", "2.35", "2.4",
            "2.5", "2.76", "2.764", "4.96", "5.04", "5.1", "8.0", "9.6",
            "14.4", "14.7", "24.0", "33.0", "34.0", "68.0", "102.0", "127.8",
            "153.6", "188.0", "204.0", "376.0", "408.0", "514.0", "564.0",
            "2304.0",
        ],
    },
]

# ─────────────────────────────────────────────────────────────────────────────
#  ATTRIBUTE MAP  (Shopify tag key → WC slug + label)
# ─────────────────────────────────────────────────────────────────────────────

ATTRIBUTE_MAP = {
    "marke":                    ("pa_marke",              "Marke"),
    "brand":                    ("pa_marke",              "Marke"),
    "lieferzeit":               ("pa_lieferzeit",         "Lieferzeit"),
    "kraftstoff":               ("pa_kraftstoff",         "Kraftstoff"),
    "abgasnorm":                ("pa_abgasnorm",          "Abgasnorm"),
    "phasen":                   ("pa_phasen",             "Ausführung Phasen"),
    "leistungsklasse":          ("pa_leistungsklasse",    "Leistungsklasse"),
    "startsystem":              ("pa_startsystem",        "Startsystem"),
    "motorhersteller":          ("pa_motorhersteller",    "Motorhersteller"),
    "spannungsregelung":        ("pa_spannungsregelung",  "Spannungsregelung"),
    "batteriekapazitaet":       ("pa_batteriekapazitaet", "Batterienennkapazität kWh"),
    "batterienennkapazitaet":   ("pa_batteriekapazitaet", "Batterienennkapazität kWh"),
}

# ─────────────────────────────────────────────────────────────────────────────
#  BRAND NORMALIZATION
# ─────────────────────────────────────────────────────────────────────────────

BRAND_NORMALIZE = {
    "Himoinsa":        "Himoinsa",
    "ITC Power":       "ITC Power",
    "Bluetti":         "Bluetti",
    "Victron":         "Victron",
    "GEKO":            "GEKO",
    "Eisemann":        "Eisemann",
    "Hybridgenerator": "Hybridgenerator",
    "Endress":         "Endress",
    "Pramac":          "Pramac",
    "SDMO Kohler":     "SDMO Kohler",
    "SDMO":            "SDMO",
    "Mosa":            "Mosa",
    "Atlas Copco":     "Atlas Copco",
    "Champion":        "Champion",
    "K&W":             "K&W",
    "RID":             "RID",
    "Genesal":         "Genesal",
    "Ferbo":           "Ferbo",
    "Yorking":         "Yorking",
    "KOMPAK":          "KOMPAK",
    "Foxtheon":        "Foxtheon",
    "ROYPOW":          "ROYPOW",
    "FRIZLEN":         "FRIZLEN",
    "BYD":             "BYD",
    "SEV":             "SEV",
    "Pressol":         "Pressol",
    "LIQUI MOLY":      "LIQUI MOLY",
    "Oest":            "Oest",
}

# ─────────────────────────────────────────────────────────────────────────────
#  CATEGORY RULES
# ─────────────────────────────────────────────────────────────────────────────

PARENT = "Stromerzeuger"

CATEGORY_RULES = [
    ("Inverter Stromerzeuger",          PARENT, lambda pt, tags: pt == "Inverter" or "Inverter Stromerzeuger" in tags),
    ("Notstromaggregate",               PARENT, lambda pt, tags: "Notstromaggregate" in tags),
    ("Zapfwellengeneratoren",           PARENT, lambda pt, tags: pt == "Zapfwellengenerator" or "Zapfwellengeneratoren" in tags),
    ("Feuerwehr - BOS",                 PARENT, lambda pt, tags: "Feuerwehr - BOS" in tags),
    ("mobile Stromerzeuger / RENTAL",   PARENT, lambda pt, tags: "mobile Stromerzeuger / RENTAL" in tags or "Mietgerät" in tags),
    ("Lichtmasten",                     PARENT, lambda pt, tags: pt == "Lichtmast" or "Lichtmasten" in tags),
    ("Baustrahler",                     PARENT, lambda pt, tags: pt == "Baustellenstrahler" or "Baustrahler" in tags),
    ("Energiespeicher",                 PARENT, lambda pt, tags: pt == "Energiespeicher" or "Energiespeicher" in tags),
    ("Gewerbespeicher",                 PARENT, lambda pt, tags: "Energiespeicher Gebäude" in tags),
    ("Solarspeicher",                   PARENT, lambda pt, tags: "Solarspeicher" in tags or pt == "Solarpaneele"),
    ("Tragbare Powerstationen",         PARENT, lambda pt, tags: pt == "Powerstations" or "Tragbare Powerstationen" in tags),
    ("Balkonkraftwerk",                 PARENT, lambda pt, tags: pt == "Balkonkraftwerk" or "Balkonkraftwerk" in tags),
    ("Hybride Stromerzeuger",           PARENT, lambda pt, tags: pt == "Hybridgenerator" or "Hybridgeneratoren" in tags),
    ("Gas-Stromerzeuger",               PARENT, lambda pt, tags: pt == "Gas Generator" or "Gas-Stromerzeuger" in tags),
    ("Tragbare Stromerzeuger",          PARENT, lambda pt, tags: "Tragbare Stromerzeuger" in tags),
    ("Schweißgeneratoren",              PARENT, lambda pt, tags: pt == "Schweißaggregat" or "Schweißgeneratoren" in tags),
    ("Motorpumpen",                     PARENT, lambda pt, tags: pt == "Motorpumpe" or "Motorpumpen" in tags),
    ("Hochdruckreiniger",               PARENT, lambda pt, tags: pt == "Hochdruckreiniger" or "Hochdruckreiniger" in tags),
    ("Lastwiderstände",                 PARENT, lambda pt, tags: pt == "Lastwiderstand" or "Lastwiderstände" in tags),
]

GENERATOR_TYPES = {
    "Diesel Generator", "Benzin Generator", "Inverter", "Gas Generator",
    "Hybridgenerator", "Zapfwellengenerator", "Schweißaggregat",
    "Lichtmast", "Baustellenstrahler", "Energiespeicher", "Powerstations",
    "Balkonkraftwerk", "Motorpumpe", "Hochdruckreiniger", "Lastwiderstand",
}


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 1 — Scrape Shopify products
# ─────────────────────────────────────────────────────────────────────────────

def scrape_shopify() -> list[dict]:
    """Paginate /products.json and return every product dict."""
    session = requests.Session()
    session.headers.update(HEADERS)
    products = []
    page = 1

    log.info("═══ STEP 1: Scraping Shopify products from %s", SHOPIFY_URL)

    while True:
        url = f"{SHOPIFY_URL}/products.json?limit={PAGE_LIMIT}&page={page}"
        try:
            resp = session.get(url, timeout=30)
            resp.raise_for_status()
        except requests.RequestException as e:
            log.error("  Page %d fetch failed: %s", page, e)
            break

        batch = resp.json().get("products", [])
        if not batch:
            break

        products.extend(batch)
        log.info("  Page %d → %d products  (total: %d)", page, len(batch), len(products))

        if len(batch) < PAGE_LIMIT:
            break

        page += 1
        time.sleep(0.5)

    log.info("  Scrape complete: %d products", len(products))

    # Save raw backup
    RAW_JSON.write_text(json.dumps(products, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("  Raw backup → %s", RAW_JSON)

    return products


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 2 — Scrape filter-sidebar attributes
# ─────────────────────────────────────────────────────────────────────────────

def _http_get(url: str) -> str:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=20) as r:
        return r.read().decode("utf-8", errors="replace")


def _handles_from_html(html: str) -> list[str]:
    handles = re.findall(r'sev-stromerzeuger\.com/products/([\w-]+)', html)
    return list(dict.fromkeys(handles))


def _scrape_filter_value(param: str, value: str) -> list[str]:
    """Return all product handles that match a single filter param=value."""
    base = f"{SHOPIFY_URL}/collections/all"
    all_handles, seen = [], set()
    page = 1

    while True:
        url = f"{base}?{param}={urllib.parse.quote(value)}&page={page}"
        try:
            html = _http_get(url)
        except Exception as e:
            log.warning("  Filter %s=%r page %d failed: %s", param, value, page, e)
            break

        new = [h for h in _handles_from_html(html) if h not in seen]
        if not new:
            break

        seen.update(new)
        all_handles.extend(new)
        page += 1
        time.sleep(DELAY)

    return all_handles


def scrape_attributes() -> dict:
    """
    For every FILTER × value, collect matching product handles.
    Returns: { handle: { pa_slug: [values] } }

    Progress is cached to ATTR_CACHE so interrupted runs resume.
    """
    log.info("═══ STEP 2: Scraping filter attributes")

    # Load previous cache (resume-safe)
    if ATTR_CACHE.exists():
        handle_attrs: dict = json.loads(ATTR_CACHE.read_text(encoding="utf-8"))
        log.info("  Loaded cache for %d handles from %s", len(handle_attrs), ATTR_CACHE)
    else:
        handle_attrs = {}

    DONE_KEY = "__done__"
    done: set = set(handle_attrs.pop(DONE_KEY, []))

    total = sum(len(f["values"]) for f in FILTERS)
    log.info("  %d filter/value combinations to scrape", total)

    with tqdm(total=total, desc="Attributes", unit="combo") as pbar:
        for flt in FILTERS:
            for value in flt["values"]:
                combo = f"{flt['param']}={value}"
                pbar.set_postfix_str(f"{flt['label']}={value[:20]}")

                if combo in done:
                    pbar.update(1)
                    continue

                handles = _scrape_filter_value(flt["param"], value)
                log.info("  [%s] = %r → %d products", flt["label"], value, len(handles))

                for h in handles:
                    handle_attrs.setdefault(h, {}).setdefault(flt["slug"], [])
                    if value not in handle_attrs[h][flt["slug"]]:
                        handle_attrs[h][flt["slug"]].append(value)

                done.add(combo)
                handle_attrs[DONE_KEY] = list(done)
                ATTR_CACHE.write_text(json.dumps(handle_attrs, ensure_ascii=False), encoding="utf-8")
                pbar.update(1)

    handle_attrs.pop(DONE_KEY, None)
    log.info("  Attribute scrape complete: %d handles with attributes", len(handle_attrs))
    return handle_attrs


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 3 — Transform Shopify → WC format
# ─────────────────────────────────────────────────────────────────────────────

def _parse_tags(raw) -> dict:
    if isinstance(raw, str):
        tags = [t.strip() for t in raw.split(",") if t.strip()]
    elif isinstance(raw, list):
        tags = [t.strip() for t in raw if t.strip()]
    else:
        return {}

    result: dict = {}
    for tag in tags:
        if ":" in tag:
            k, _, v = tag.partition(":")
            result.setdefault(k.strip().lower(), []).append(v.strip())
        else:
            result.setdefault("__plain__", []).append(tag)
    return result


def _build_wc_attributes(shopify_product: dict) -> list[dict]:
    wc: dict = {}

    # From tags
    for k, vals in _parse_tags(shopify_product.get("tags", "")).items():
        if k in ATTRIBUTE_MAP:
            slug, label = ATTRIBUTE_MAP[k]
            entry = wc.setdefault(slug, {"name": label, "slug": slug,
                                          "options": [], "visible": True, "variation": False})
            for v in vals:
                if v not in entry["options"]:
                    entry["options"].append(v)

    # From Shopify options
    for opt in shopify_product.get("options", []):
        k = opt.get("name", "").lower()
        if k in ATTRIBUTE_MAP:
            slug, label = ATTRIBUTE_MAP[k]
            vals = [v for v in opt.get("values", []) if v and v != "Default Title"]
            if vals:
                entry = wc.setdefault(slug, {"name": label, "slug": slug,
                                              "options": [], "visible": True,
                                              "variation": len(shopify_product.get("variants", [])) > 1})
                for v in vals:
                    if v not in entry["options"]:
                        entry["options"].append(v)

    # Vendor → Marke fallback
    vendor = shopify_product.get("vendor", "").strip()
    if vendor:
        slug, label = ATTRIBUTE_MAP["marke"]
        entry = wc.setdefault(slug, {"name": label, "slug": slug,
                                      "options": [], "visible": True, "variation": False})
        if vendor not in entry["options"]:
            entry["options"].insert(0, vendor)

    return list(wc.values())


def shopify_to_wc(p: dict) -> dict:
    variants   = p.get("variants", [])
    first      = variants[0] if variants else {}
    images     = p.get("images", [])
    has_vars   = len(variants) > 1

    wc_images = [{"src": i["src"], "alt": i.get("alt") or p.get("title", "")}
                 for i in images if i.get("src")]

    payload = {
        "name":              p.get("title", ""),
        "slug":              p.get("handle", ""),
        "type":              "simple",
        "status":            "publish" if p.get("published_at") else "draft",
        "description":       p.get("body_html", "") or "",
        "short_description": "",
        "sku":               first.get("sku", "") or str(p.get("id", "")),
        "regular_price":     str(first.get("price", "0") or "0"),
        "sale_price":        str(first.get("compare_at_price", "") or ""),
        "manage_stock":      first.get("inventory_quantity") is not None,
        "stock_quantity":    first.get("inventory_quantity"),
        "images":            wc_images,
        "attributes":        _build_wc_attributes(p),
        "categories":        [],
        "meta_data": [
            {"key": "_shopify_id",     "value": str(p.get("id", ""))},
            {"key": "_shopify_handle", "value": p.get("handle", "")},
        ],
    }

    if has_vars:
        payload["_shopify_variants"] = variants  # stored for future variant support

    return payload


def transform(raw_products: list[dict]) -> tuple[list[dict], dict]:
    """Transform all Shopify products → WC payloads. Returns (payloads, raw_by_handle)."""
    log.info("═══ STEP 3: Transforming %d products to WC format", len(raw_products))
    payloads = []
    raw_by_handle = {}

    for p in tqdm(raw_products, desc="Transform", unit="prod"):
        handle = p.get("handle", "")
        raw_by_handle[handle] = p
        payloads.append(shopify_to_wc(p))

    log.info("  Transformed: %d products", len(payloads))
    return payloads, raw_by_handle


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 4 — Inject scraped attributes + categories + brand normalization
# ─────────────────────────────────────────────────────────────────────────────

def _get_categories(product_type: str, tags_raw) -> list[dict]:
    if isinstance(tags_raw, str):
        tags = {t.strip() for t in tags_raw.split(",") if t.strip()}
    else:
        tags = set(tags_raw or [])

    cats, names = [], set()
    for name, parent, match_fn in CATEGORY_RULES:
        if match_fn(product_type, tags):
            if name not in names:
                cats.append({"name": name, "parent": parent})
                names.add(name)
            if parent and parent not in names:
                cats.append({"name": parent, "parent": None})
                names.add(parent)

    if not cats and (product_type in GENERATOR_TYPES or "Stromerzeuger" in tags):
        cats = [{"name": PARENT, "parent": None}]

    return cats


def enrich(payloads: list[dict], handle_attrs: dict, raw_by_handle: dict) -> list[dict]:
    """Inject sidebar-scraped attributes, categories, and normalise brands."""
    log.info("═══ STEP 4: Enriching attributes / categories / brands")

    for payload in tqdm(payloads, desc="Enrich", unit="prod"):
        handle = payload.get("slug", "")
        raw    = raw_by_handle.get(handle, {})

        # ── Inject scraped sidebar attributes ────────────────────────────
        scraped = handle_attrs.get(handle, {})
        existing_slugs = {a["slug"] for a in payload["attributes"]}

        for pa_slug, values in scraped.items():
            # Find the matching label from FILTERS
            label = next(
                (f["label"] for f in FILTERS if f["slug"] == pa_slug),
                pa_slug.replace("pa_", "").capitalize()
            )

            if pa_slug in existing_slugs:
                # Merge into existing attribute
                for attr in payload["attributes"]:
                    if attr["slug"] == pa_slug:
                        for v in values:
                            if v not in attr["options"]:
                                attr["options"].append(v)
                        break
            else:
                payload["attributes"].append({
                    "name": label,
                    "slug": pa_slug,
                    "options": values,
                    "visible": True,
                    "variation": False,
                })
                existing_slugs.add(pa_slug)

        # ── Categories ───────────────────────────────────────────────────
        payload["categories"] = _get_categories(
            raw.get("product_type", ""),
            raw.get("tags", [])
        )

        # ── Normalize brand (pa_marke) ───────────────────────────────────
        for attr in payload["attributes"]:
            if attr["slug"] == "pa_marke":
                attr["options"] = [BRAND_NORMALIZE.get(b, b) for b in attr["options"]]
                break

    log.info("  Enrichment complete")
    return payloads


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 5 — Clean / deduplicate → plugin_products.json
# ─────────────────────────────────────────────────────────────────────────────

def _slugify(text: str) -> str:
    text = text.lower().strip()
    text = re.sub(r'[^\w\s-]', '', text)
    text = re.sub(r'[\s_]+', '-', text)
    return re.sub(r'-+', '-', text).strip('-')


def prepare(payloads: list[dict]) -> list[dict]:
    """Strip internal fields, dedup by slug, validate, write output file."""
    log.info("═══ STEP 5: Preparing final JSON")

    seen_slugs = {}
    cleaned    = []
    dupes      = 0

    for p in payloads:
        # Remove fields the PHP plugin doesn't use
        p.pop("_shopify_variants", None)

        # Ensure slug
        if not p.get("slug"):
            p["slug"] = _slugify(p.get("sku", "") or p.get("name", "")) or f"product-{len(cleaned)}"

        # Ensure required fields
        p.setdefault("status", "publish")
        p.setdefault("type", "simple")

        # Normalise prices
        for field in ("regular_price", "sale_price"):
            if field in p:
                p[field] = str(p[field]) if p[field] is not None else ""

        # Dedup
        slug = p["slug"]
        if slug in seen_slugs:
            dupes += 1
            continue
        seen_slugs[slug] = True

        # Validate images shape
        if "images" in p:
            p["images"] = [i for i in p["images"]
                           if isinstance(i, dict) and i.get("src")]

        # Validate attributes shape
        if "attributes" in p:
            p["attributes"] = [a for a in p["attributes"]
                                if a.get("slug") and isinstance(a.get("options"), list) and a["options"]]

        cleaned.append(p)

    OUTPUT_JSON.write_text(
        json.dumps(cleaned, indent=2, ensure_ascii=False),
        encoding="utf-8"
    )

    size_kb = OUTPUT_JSON.stat().st_size // 1024
    log.info("  Output: %d products  (removed %d dupes)  →  %s  (%d KB)",
             len(cleaned), dupes, OUTPUT_JSON, size_kb)

    return cleaned


# ─────────────────────────────────────────────────────────────────────────────
#  STEP 6 — Push to WordPress REST API
# ─────────────────────────────────────────────────────────────────────────────

def push_to_wordpress(products: list[dict]) -> bool:
    """
    POST the product list to the plugin's REST endpoint.
    Endpoint: POST {WP_URL}/wp-json/wcps/v1/push-json
    Header:   X-WCPS-API-Key: {WP_API_KEY}
    """
    if not WP_URL or not WP_API_KEY:
        log.warning("═══ STEP 6: Skipped — WP_URL or WP_API_KEY not set in CONFIG")
        return False

    endpoint = f"{WP_URL.rstrip('/')}/wp-json/wcps/v1/push-json"
    log.info("═══ STEP 6: Pushing %d products to %s", len(products), endpoint)

    body = json.dumps(products, ensure_ascii=False).encode("utf-8")

    try:
        resp = requests.post(
            endpoint,
            data=body,
            headers={
                **HEADERS,
                "Content-Type": "application/json; charset=utf-8",
                "X-WCPS-API-Key": WP_API_KEY,
            },
            timeout=120,
        )
    except requests.RequestException as e:
        log.error("  Push failed (network): %s", e)
        return False

    if resp.status_code == 200:
        try:
            data = resp.json()
            log.info("  Push successful: %s", data.get("message", "OK"))
        except Exception:
            log.info("  Push successful (status 200)")
        return True
    else:
        log.error("  Push failed: HTTP %d — %s", resp.status_code, resp.text[:300])
        return False


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────────────────────────────────────

def main():
    log.info("╔══════════════════════════════════════════════════════════════╗")
    log.info("║             SEV → WooCommerce Pipeline                      ║")
    log.info("╚══════════════════════════════════════════════════════════════╝")

    # 1. Scrape raw products
    raw_products = scrape_shopify()

    # 2. Scrape filter sidebar attributes (resumable)
    handle_attrs = scrape_attributes()

    # 3. Transform
    payloads, raw_by_handle = transform(raw_products)

    # 4. Enrich
    payloads = enrich(payloads, handle_attrs, raw_by_handle)

    # 5. Prepare + write file
    products = prepare(payloads)

    # 6. Push to WordPress
    if not LOCAL_ONLY:
        push_to_wordpress(products)
    else:
        log.info("═══ STEP 6: LOCAL_ONLY mode — skipping REST push")
        log.info("  Upload %s manually via WP → Product Sync → Upload JSON", OUTPUT_JSON)

    log.info("Pipeline complete. %d products ready.", len(products))


if __name__ == "__main__":
    main()
