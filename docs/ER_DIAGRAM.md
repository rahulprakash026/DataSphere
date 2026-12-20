# Data Models: Relational ER, HBase Schema & Cassandra Query-Driven Model

## 1. Relational / Hive Warehouse ER Diagram

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : referenced_in
    ORDERS ||--|| PAYMENTS : paid_by
    ORDERS ||--o| REVIEWS : reviewed_for
    CUSTOMERS ||--o{ REVIEWS : writes
    PRODUCTS ||--o{ REVIEWS : receives

    CUSTOMERS {
        string customer_id PK
        string first_name
        string last_name
        string full_name
        string email
        string phone
        string city
        string state
        string country
        date signup_date
        string loyalty_tier
    }
    PRODUCTS {
        string product_id PK
        string product_name
        string category
        string sub_category
        string brand
        decimal unit_price
        decimal cost_price
        int stock_qty
        decimal rating_avg
        date created_date
    }
    ORDERS {
        string order_id PK
        string customer_id FK
        date order_date
        timestamp order_timestamp
        string city
        string country
        string order_status
        decimal total_amount
        int item_count
        string payment_method
        string payment_status
    }
    ORDER_ITEMS {
        string order_item_id PK
        string order_id FK
        string product_id FK
        string category
        string product_name
        int quantity
        decimal unit_price
        decimal line_total
        date order_date
    }
    PAYMENTS {
        string payment_id PK
        string order_id FK
        string customer_id FK
        date payment_date
        string payment_method
        string payment_status
        decimal amount
        string transaction_ref
    }
    REVIEWS {
        string review_id PK
        string order_id FK
        string product_id FK
        string customer_id FK
        int rating
        string review_title
        string review_comment
        date review_date
        boolean verified_purchase
    }
```

## 2. HBase Row-Key & Column-Family Design

| Table | Row Key Pattern | Example | Column Families | Why This Key? |
|---|---|---|---|---|
| `ecommerce:customers` | `<reversed_digits>#CUST` | `CUST000123` → `321000#CUST` | `profile`, `contact`, `stats` | Sequential numeric IDs cause RegionServer write hotspotting; reversing spreads writes evenly across regions. |
| `ecommerce:products` | `<CAT4>#<product_id>` | `ELEC#PROD00001` | `info`, `pricing`, `metrics` | Enables fast category-scoped prefix scans (`ROWPREFIXFILTER => 'ELEC#'`) without full table scans. |

## 3. Cassandra Query-Driven Table Model (`ecommerce_keyspace`)

| Table | Primary Key | Clustering Order | Target Access Pattern |
|---|---|---|---|
| `customer_orders` | `((customer_id), order_date, order_id)` | `order_date DESC, order_id DESC` | Fetch a customer's newest orders in one partition read |
| `order_history` | `((order_id), status_timestamp)` | `status_timestamp DESC` | Audit trail of all lifecycle status changes for one order |
| `customer_activity` | `((customer_id, activity_month), activity_timestamp, event_id)` | `activity_timestamp DESC, event_id DESC` | Monthly time-bucketed event stream (prevents unbounded partition growth!) |
| `product_purchase_history` | `((product_id), purchase_date, order_id, order_item_id)` | `purchase_date DESC, order_id DESC, order_item_id ASC` | Recent purchases for a product; `order_item_id` ensures zero silent overwrites when an order buys the same SKU twice |
