# Smart Inventory Tracking System (SITS)
**Author:** Mutai Kiprop Brian – BSCIT-05-0827/2023, Zetech University

---

## Features
- Real-time stock visibility via Server-Sent Events (SSE) – dashboard updates without refresh
- Role-based access control (Admin / Staff)
- Full audit trail for every stock movement
- Auto-generated SKU codes
- Low-stock threshold alerts (live toast + dashboard banner)
- Predictive stockout forecasting using linear regression (scikit-learn)
- REST API v1 with API key authentication for external integrations
- Webhook dispatch on stock events (low_stock, stock_in, stock_out)
- CSV and JSON data export
- SQLite with WAL mode + automatic backups

---

## Project Structure

```
SITS/
├── app.py                   # Main Flask application
├── requirements.txt         # Python dependencies
├── README.md
├── instance/
│   ├── sits.db              # SQLite database (auto-created)
│   └── backups/             # Automatic DB backups
└── templates/
    ├── base.html            # Shared layout + SSE client
    ├── login.html
    ├── register.html
    ├── dashboard.html       # Live charts + stat cards
    ├── inventory.html       # Full CRUD + modals
    ├── logs.html            # Paginated audit log
    ├── forecast.html        # Predictive analytics
    └── api_keys.html        # API key + webhook management
```

---

## Installation

### 1. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 2. Run the application

```bash
python app.py
```

The server starts on `http://0.0.0.0:5000`.

### 3. Open in browser

On the same computer: `http://localhost:5000`
From other devices on the same network: `http://<server-ip>:5000`

---

## Default Login Credentials

| Role  | Email               | Password   |
|-------|---------------------|------------|
| Admin | admin@sits.local    | admin123   |
| Staff | staff@sits.local    | staff123   |

**Change these passwords immediately after first login.**

---

## REST API (External Integrations)

All v1 endpoints require the `X-API-Key` header.
Generate a key from the Admin panel → API Keys & Webhooks.

| Method | Endpoint                        | Description                  |
|--------|---------------------------------|------------------------------|
| GET    | `/api/v1/products`              | List all active products      |
| GET    | `/api/v1/products/<sku>`        | Single product detail         |
| POST   | `/api/v1/stock_adjustment`      | Adjust stock in or out        |
| GET    | `/api/v1/low_stock`             | Products below threshold      |
| GET    | `/api/v1/forecast`              | Predictive stockout forecast  |

### Example (curl)

```bash
# List all products
curl -H "X-API-Key: your-key-here" http://localhost:5000/api/v1/products

# Stock in 20 units of SKU-0002
curl -X POST http://localhost:5000/api/v1/stock_adjustment \
  -H "X-API-Key: your-key-here" \
  -H "Content-Type: application/json" \
  -d '{"sku":"SKU-0002","quantity":20,"direction":"in","notes":"Delivery received"}'
```

---

## Real-time Events (SSE)

The browser connects to `/api/stream` automatically.
The server pushes these events:

| Event type       | Trigger                             |
|------------------|-------------------------------------|
| `stock_update`   | Any quantity change                 |
| `low_stock_alert`| Quantity drops below threshold      |
| `product_deleted`| Product soft-deleted by admin       |
| `ping`           | Heartbeat every 25 seconds          |

---

## Webhooks

Register external URLs in Admin → API Keys & Webhooks.
Supported event filters: `all`, `stock_in`, `stock_out`, `low_stock`.

Example payload (low_stock):
```json
{
  "event":     "low_stock",
  "sku":       "SKU-0001",
  "quantity":  2,
  "threshold": 5
}
```

---

## Forecast

The `/api/forecast` and `/api/v1/forecast` endpoints return per-product predictions:
- `days_to_stockout` – estimated days before stock hits zero
- `reorder_date` – calendar date to reorder by
- `daily_consumption` – average units consumed per day
- `confidence` – `high` (10+ data points) / `medium` (3–9) / `low` (<3) / `insufficient data`
- `urgency` – `critical` (≤7 days) / `warning` (8–14) / `ok` (>14) / `no data`

---

## Environment Variables

| Variable      | Default                              | Description              |
|---------------|--------------------------------------|--------------------------|
| `SITS_SECRET` | `sits-dev-secret-change-in-prod-2024`| Flask session secret key |

Set in production:
```bash
export SITS_SECRET="a-long-random-string-here"
python app.py
```
