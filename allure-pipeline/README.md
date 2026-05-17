# AllureCommerce ERP Integration Pipeline

**Candidate:** Prajwal Nair  
**Tool:** Java 17 + Maven + OkHttp + Apache Commons CSV + Jackson  
**Assignment:** Data Integration Specialist — Allure Commerce

---

## What This Does

End-to-end integration pipeline that:
1. **Authenticates** with the AllureCommerce ERP API (token refresh handled automatically)
2. **Products Pipeline** — reads `allure_products_RAW.csv`, validates, transforms, deduplicates, and pushes to ERP
3. **Orders Pipeline** — reads `allure_orders_RAW.csv`, filters test/refunded orders, parses line items, handles currency conversion, loyalty/gift card adjustments, creates missing customers, deduplicates, pushes orders
4. **Failed records** are written to `output/failed_records.csv` with row reference, reason, and timestamp
5. **High-value alerts** (orders > ₹15,000) are logged to console/file (webhook-ready)

---

## Project Structure

```
allure-pipeline/
├── src/main/java/com/allure/pipeline/
│   ├── AllurePipelineMain.java        # Entry point
│   ├── service/
│   │   ├── AuthService.java           # Token obtain + refresh
│   │   ├── ERPClient.java             # HTTP client (retry, rate limit, body-error trap)
│   │   ├── ProductPipelineService.java # Products CSV → ERP
│   │   └── OrderPipelineService.java  # Orders CSV → ERP
│   └── util/
│       ├── RateLimiter.java           # Sliding-window rate limiter (55 req/min)
│       └── FailedRecordLogger.java    # Failed records CSV writer
├── data/                              # Place input CSVs here
├── output/                            # Pipeline logs + failed_records.csv written here
├── pom.xml
├── Dockerfile
└── docker-compose.yml
```

---

## Prerequisites

- **Java 17+** (or Docker)
- **Maven 3.8+** (or Docker)

---

## Running with Docker (Recommended)

```bash
# 1. Place input CSVs in the data/ folder
mkdir -p data output
cp /path/to/allure_products_RAW.csv data/
cp /path/to/allure_orders_RAW.csv   data/

# 2. Build and run
docker-compose up --build

# 3. Check output
cat output/failed_records.csv
cat output/pipeline.log
```

---

## Running Locally (Maven)

```bash
# Build fat JAR
mvn package -DskipTests

# Prepare data folder
mkdir -p data output
cp /path/to/allure_products_RAW.csv data/
cp /path/to/allure_orders_RAW.csv   data/

# Run
java -jar target/erp-pipeline-1.0.0.jar

# Override paths via env variables:
ERP_BASE_URL=https://allurecommerce-erp.onrender.com \
PRODUCTS_CSV=data/allure_products_RAW.csv \
ORDERS_CSV=data/allure_orders_RAW.csv \
java -jar target/erp-pipeline-1.0.0.jar
```

---

## Key Design Decisions

| Concern | Decision |
|---|---|
| Rate limiting | Sliding-window, 55 req/min (5 below ERP limit) |
| Token refresh | Checked before every request; auto-refreshed 5 min before expiry |
| HTTP 200 body-error | Always inspected for `{"status":"error"}` before treating as success |
| 429 handling | 60-second full back-off + retry |
| 500 handling | Exponential backoff 2s → 4s → 8s, max 3 retries |
| Idempotency | GET /products/search and GET /orders/search before every POST |
| Currency | USD×83.50, EUR×90.75, all amounts in INR to ERP |
| Loyalty points | 1 point = ₹1, logged in payload; effective total calculated for alerts |
| Gift cards | Deducted from total; capped if it exceeds order total |
| Null SKU items | Removed per spec; order skipped if all items gone |
| HTML description | Stripped via regex before push |
| Barcode | Scientific notation (8.9E12) converted to long string |
| Weight | kg×1000, lbs×453.592, result cast to int grams |
| Date formats | ISO 8601, Unix epoch, MM/DD/YYYY, DD/MM/YYYY, DD-MM-YYYY |

---

## Output Files

| File | Contents |
|---|---|
| `output/pipeline.log` | Full run log with timestamps |
| `output/failed_records.csv` | record_type, row_reference, error_reason, timestamp |

---

## Data Quality Issues Found

See the Design Document (Deliverable 1) for the full audit. Summary:
- Row 3 (KURTA-BLU-M): duplicate in products file, vendor name inconsistency
- Row 5 (PALAZZO-WHT): price in USD, negative inventory, http:// image URL
- Row 9 (ANARKALI-PNK): status = "ACTIVE" (needs lowercase)
- Row 15 (SHERWANI-WHT): status = "archived" — skip
- Row 16 (LEHENGA-ROYAL): compare_at_price < price (30000 < 35000)
- Row 10 (STOLE-PASH): price in EUR, weight in lbs, barcode in scientific notation
- Orders: mixed date formats, refunded order, test order, null-SKU line item, invalid email, scientific-notation phone, ₹ symbol in price fields
