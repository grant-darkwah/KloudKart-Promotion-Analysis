# Data findings — Kloud Kart

*Every raw source examined; reconciliation complete for the first full build.
Finance's corrections are applied (F-05).*

## Summary

The exports hold 107.9 million shopper events and 5.3 million order lines from two
platforms. Nine real problems were found. Four would change Nana's answer if
missed: app orders stamped an hour late cut every flash sale from March 2025 to
April 2026 by 14-20% of its orders; renamed events would show zero views and cart
adds for every promotion after mid-July 2025; one wholesale buyer is 35% of
revenue and can swing a sale's result alone; and November 2025, the Black Friday
month, was exported twice. Each has a decision and a check. Twelve things that
look wrong were tested and are genuine. The product catalogue and promotion
calendar are clean, and every product in orders and events is in the catalogue.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw order lines, 25 exports | 5,310,290 | | |
| Older copy of November 2025 | 5,089,479 | -220,811 | Superseded by the 5 January 2026 export |
| Raw events, 9,229 files | 107,923,388 | | |
| Second delivery of February 2026 events | 107,493,893 | -429,495 | Exact repeat delivered in the 16 February 2026 folder |
| Events outside 1 Oct 2024 to 30 Sep 2026 | 107,493,310 | -583 | Outside the history period |

| **Curated order lines** (`lake.kloudkart.order_lines`) | **5,089,479** | | 5,310,290 raw = 5,089,479 curated + 220,811 rejected, difference 0 |
| **Curated events** (`lake.kloudkart.events`) | **107,493,310** | | 107,923,388 raw = 107,493,310 curated + 430,078 rejected, difference 0 |

Raw counts come from every file's own row count; curated and rejected counts from
the tables, after the full build of 18 December 2026 (run `2dbf0768e4b2`). Every
rejected row is in `lake.kloudkart.rejects` with its reason and the whole raw row.

## Findings, ranked by risk

Ranked by how far each would move the promotion results if missed. The numbers are only
labels: F-09 was written up last but ranks seventh.

### F-01: App order times are one hour late — Severity: High

- **What it is:** every order placed in the app from 1 March 2025 to 30 April 2026 is stamped one hour later than it happened. Web and WhatsApp are unaffected.
- **How I detected it:** monthly exports ran to about 00:59 on the 1st of the next month in exactly this period. Each order's time was then compared with the shopper's own purchase event (`profile_order_times.py`).
- **Scale:** 724,621 orders. The gap is always about one hour; no order falls outside "same time" or "one hour later".
- **Effect on the client's number:** every two-hour flash sale in the period loses 14-20% of its orders. 36,406 of 135,017 app promotion lines fall outside their own sale. Black Friday 2025 loses about 1%.
- **What I did about it:** decision: subtract one hour, keep the original time, and flag the row as adjusted. Affected rows are chosen by the export they came in (2 April 2025 to 2 May 2026), not by the recorded time. The first version used the time and wrongly moved 27 correct orders from just after midnight on 1 May 2026 into April; `check_rules.py` caught it. In that hour 42 late orders sit in the May export and the 27 correct ones in the June export. After the change all 135,017 app promotion lines fall inside their window.
- **Residual risk:** the cause is unknown, so the rule rests on channel and export dates, not on a fix confirmed by the platform team.

### F-02: Event names changed with the new platform — Severity: High

- **What it is:** from 13 July 2025, `page_view` is written as `view` and `cart_add` as `add_to_cart`.
- **How I detected it:** counted event types by platform (`profile_events.py`).
- **Scale:** every view and cart add after the switch: 54.4 million views and 7.4 million cart adds.
- **Effect on the client's number:** a report that looks for the old names, as Adwoa's does, shows zero views and zero cart adds for every promotion after mid-July 2025, with no error.
- **What I did about it:** map both platforms to one set of names, and stop the load if an unknown event type appears.
- **Residual risk:** none known for these five types.

### F-03: One wholesale customer is 35% of revenue — Severity: High

- **What it is:** customer 100001 buys up to 200 of an item, across 11,849 orders in two years.
- **How I detected it:** the largest quantity on a line was 200; grouping large quantities by customer (`profile_orders_followup.py`).
- **Scale:** 35,637 lines, 35.4% of net revenue over all statuses. Inside promotion windows about GHS 175 million; the next customer has GHS 0.5 million.
- **Effect on the client's number:** a promotion's revenue lift can depend on whether this one buyer ordered that day.
- **What I did about it:** decision: the sales look real, so keep them all, flag them, and report wholesale apart from ordinary shoppers.
- **Residual risk:** "wholesale" is inferred from behaviour. Nobody at Kloud Kart has confirmed it.

### F-04: November 2025 was exported twice — Severity: High

- **What it is:** the 5 January 2026 export repeats all of the 2 December 2025 export.
- **How I detected it:** 25 exports for 24 months, two with the same row count; then a line-by-line comparison (`profile_orders.py`).
- **Scale:** 220,811 lines. Only `status` differs, on 31,012 lines, and only from `pending` to a final status.
- **Effect on the client's number:** revenue doubles for November 2025, which holds Black Friday and three flash sales. Any ordinary November day used for comparison is doubled too.
- **What I did about it:** decision: keep the later export for each order line; keep the older copy as rejected rows with a reason.
- **Residual risk:** November now has final statuses while other months still show 7-14% `pending`, so cancellations and returns are more complete for November than elsewhere.

### F-05: Flash sale FS2603A has no discount recorded on app orders — Severity: Medium

- **What it is:** app order lines in the 17 March 2026 fashion sale carry the promotion code but a discount of zero.
- **How I detected it:** counted promotion lines with no discount, by promotion and channel.
- **Scale:** 1,884 lines, all in this one sale.
- **Effect on the client's number:** net revenue for that sale is too high, so it looks more profitable than it was.
- **What I did about it:** Finance's correction list covers all 1,884 lines, each at 25% of the line. Applied on 18 December 2026: the sale's discounts rise from GHS 330,590.75 to 678,173.26, and its net revenue falls by GHS 347,582.51 (15%), from 2,382,056.08 to 2,034,473.57 (all order statuses, wholesale included). The earlier figures remain available under the tag `before_finance_corrections`.
- **Residual risk:** the list is 1,891 rows: two lines are listed twice (applied once) and five rows, worth GHS 1,136, name orders that do not exist (not applied; a question for Finance).

### F-06: February 2026 events were delivered twice — Severity: Medium

- **What it is:** the folder for 16 February 2026 repeats events already delivered in the folders for 9-15 February.
- **How I detected it:** 10-12 February had about twice the usual traffic with no promotion; event ids appearing more than once all came from this folder. Every column of every pair matches (`check_repeat_copies.py`).
- **Scale:** 429,495 events, including 20,411 purchases. Mostly 10-12 February.
- **Effect on the client's number:** doubles views, cart adds and purchases on 10-12 February. Those days could be picked as "ordinary days" for comparing February sales, which would make the sales look weaker.
- **What I did about it:** decision: keep the first delivery and reject the repeat with a reason. After that, February's purchase events equal its order lines (209,168, with app times corrected as in F-01).
- **Residual risk:** relies on event ids being unique. Repeats with a new id would not be caught.

### F-09: Event prices change from cedis to pesewas — Severity: Medium

- **What it is:** the new platform records the price on each event in pesewas (`price_pesewas`, a whole number); the old one used cedis (`price_ghs`). One cedi is 100 pesewas.
- **How I detected it:** compared the columns of both platforms' files, then every event price with the product's catalogue price (`profile_events.py`, `profile_reference.py`).
- **Scale:** 67.6 million events with a price, everything from 13 July 2025.
- **Effect on the client's number:** promotion revenue comes from order lines, so it would not change. Read with the old column name, the new platform's event prices come out empty. Read as cedis, they are 100 times too high, and so is any later sum of event prices, such as abandoned carts.
- **What I did about it:** each platform is read with its own column list, and prices are stored in cedis. The job stops if an event price falls outside the expected range around the catalogue price. After conversion the middle price is GHS 149.99 on the old platform and 133.99 on the new.
- **Residual risk:** none known. The same files also mark times as UTC and add an app version; both are handled the same way.

### F-07: Anonymous shoppers are recorded differently — Severity: Low

- **What it is:** the old platform leaves `customer_id` blank for shoppers who are not logged in; the new platform writes `0`.
- **How I detected it:** "customer 0" was the busiest customer by far, with 22.7 million events and no purchases.
- **Scale:** 22.7 million new-platform events; 11.0 million old-platform events are blank.
- **Effect on the client's number:** customer counts and per-customer figures would include one enormous fake customer.
- **What I did about it:** treat `0` as blank.
- **Residual risk:** none known.

### F-08: Events just outside the history period — Severity: Low

- **What it is:** a few events from 30 September 2024 and 1 October 2026.
- **How I detected it:** first and last event per platform.
- **Scale:** 583 events, within 41 minutes of the edges.
- **Effect on the client's number:** negligible; the stated period would no longer be accurate.
- **What I did about it:** decision: reject as outside the period, with a reason.
- **Residual risk:** none.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| About twice as many purchases as orders | Suggests duplicate events | The storefront writes one purchase event per order line. On the old platform the two counts match exactly (1,672,489). |
| 10,773 order lines priced at zero | Suggests missing prices | All carry the code `FREEGIFT`, have quantity 1, and sit in an order that also has a paid line. |
| `FREEGIFT` is not in the promotion calendar | Suggests an unknown promotion | It marks a free item, not a timed promotion. |
| Almost no activity on 12-13 July 2025 | Suggests lost data | Both events and orders stop together (36 orders on the 12th, none on the 13th) between the two platforms: the shop was closed for the switch. Decision: keep, but never use these days as ordinary days. |
| Flash-sale days have about 1.7 times normal traffic, Black Friday about 2.5 times | Looks like a spike to remove | It is the promotion effect we are measuring. |
| Every December day has about 1.6 times normal traffic | Looks like a spike | Christmas season. A December promotion must be compared with other December days. |
| Some days look unusually quiet, such as 27 Nov 2024 and 7 Jan 2026 | Suggests missing data | Their comparison weeks include Black Friday or Christmas, which made "normal" look high. |
| Events land in a folder up to 7 days after they happened | Looks misfiled | Late delivery is normal for clickstream. Months must be chosen by when the event happened, not by folder. |
| About 400 sessions a month with 60+ events and no purchase | Looks like bots | In June 2026 they have the same median gap between clicks as other sessions (27 s), the same daily rhythm and device mix, add to cart and wishlist, and come from 221 different customers. They are long browsing sessions, 0.5% of events. Kept. |
| Customer IDs change from `1` to `C0000001` | Suggests two sets of customers | The new platform writes the same number with a prefix and padding. For every one of 2,894,210 orders with a purchase event, the order's customer matches the event's customer. |
| Black Friday lines span every category, unlike the calendar's other promotions | Looks like codes on the wrong products | Black Friday's category is `ALL`: it covers the whole shop for 24 hours. |
| Prices in purchase events are often below the catalogue price | Looks like wrong prices | Events record the price paid after the promotion discount. Order lines record the catalogue price and the discount separately; every order price equals the catalogue price. |

## Could not verify

- Which orders Finance's five "customer complaint refund" rows refer to.
- Why the app clock was wrong, and whether other app data was affected.
- The final outcome of order lines still marked `pending` outside November 2025.
- Product cost or margin: none is supplied, so profit cannot be calculated.
- Whether customer 100001 is a wholesale or business account: inferred from behaviour only.
- Whether 12-13 July 2025 were planned closure days: inferred from events and orders stopping together.
