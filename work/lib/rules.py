"""Every cleaning decision, in one place. Each points to its finding in
work/data_findings.md, so a reader can see why the rule exists."""

from datetime import date

# The history the brief asks for: 1 Oct 2024 to 30 Sep 2026 (F-08).
FIRST_MONTH = date(2024, 10, 1)
LAST_MONTH = date(2026, 9, 1)
HISTORY_START = "2024-10-01 00:00:00"
HISTORY_END = "2026-10-01 00:00:00"  # exclusive

# One set of event names, the new platform's (F-02, user decision).
OLD_EVENT_TYPES = {"page_view": "view", "cart_add": "add_to_cart", "search": "search",
                   "wishlist": "wishlist", "purchase": "purchase"}
NEW_EVENT_TYPES = {t: t for t in ("view", "add_to_cart", "search", "wishlist", "purchase")}

# Values that change a number if they change. Anything else stops the run.
ORDER_STATUSES = {"delivered", "pending", "cancelled", "returned"}
ORDER_CHANNELS = {"web", "app", "whatsapp"}

# App orders recorded one hour late (F-01), chosen by the export they came in.
# The recorded time cannot decide it: between 00:00 and 01:00 on 1 May 2026 it
# holds both late April orders and correct May orders. Each export holds one
# month of orders, so these dates mean March 2025 to April 2026 (inclusive).
APP_CLOCK_FIRST_EXPORT = date(2025, 4, 2)
APP_CLOCK_LAST_EXPORT = date(2026, 5, 2)

# Reviewed wholesale customers (F-03, user decision: a named list, not a rule).
WHOLESALE_CUSTOMERS = [
    (100001, "Orders up to 200 of an item, 11,849 orders, 35% of revenue (data_findings F-03)",
     "2026-12-17"),
]

# Event prices are the price paid: list price less up to 40% promotion
# discount, or zero for a free gift. Anything else suggests a unit change.
EVENT_PRICE_RATIO = (0.5, 1.0)

# The shop was closed for the platform switch: never an ordinary day.
CLOSED_DAYS = ["2025-07-12", "2025-07-13"]
