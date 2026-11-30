# Exercise 1 - Bronze, Silver, Gold PySpark Pipeline

## Project Overview

This project implements a Medallion Architecture (Bronze → Silver → Gold) using Microsoft Fabric, Lakehouse, PySpark, Delta Tables, and Data Factory Pipelines.

### Source Files

#### orders.csv

Contains:

- order_id
- customer_id
- order_ts
- amount
- status

#### events.jsonl

Contains:

- event_id
- order_id
- event_type
- items (nested array)
  - sku
  - qty
  - price

The dataset includes:

- Duplicate orders
- Invalid amounts
- Missing values
- Nested JSON data

---

## Solution Architecture

```text
orders.csv
events.jsonl
      |
      ▼
   Bronze Layer
      |
      ▼
   Silver Layer
      |
      ▼
    Gold Layer
```

### Bronze Layer

- Loads raw data without modification
- Adds load timestamp
- Adds source file name

### Silver Layer

- Data type conversion
- Duplicate removal
- Bad record quarantine handling
- Items array explosion

### Gold Layer

- Daily Revenue by Status
- Top 10 SKUs Per Day

---

## Technologies Used

- Microsoft Fabric
- Lakehouse
- Data Factory Pipeline
- PySpark
- Spark SQL
- Delta Lake
- Window Functions

---

## How to Run the Project

### Step 1: Create a Fabric Workspace

Create a new Microsoft Fabric Workspace.

---

### Step 2: Create a Lakehouse

Create a Lakehouse named:

```text
clntal.com
```

---

### Step 3: create a notebook for a sample data

[Uploading sample_data.ipynb…]()


```text
Files/orders/orders.csv

Files/events/events.jsonl
```

---

### Step 4: Create Notebooks

Create the following notebooks:

```text
01_Bronze_Load

02_Silver_Transform

03_Gold_Transform
```

Copy the corresponding code into each notebook.

---

## Execution Order

Run notebooks in the following sequence:

### 1. Bronze Notebook

```text
01_Bronze_Load
```

Creates:

```text
bronze_orders

bronze_events
```

---

### 2. Silver Notebook

```text
02_Silver_Transform
```

Creates:

```text
silver_orders

silver_events

silver_quarantine_orders
```

Functions:

- Data type conversion
- Deduplication using Window Function
- Quarantine records
- Explode nested items array

---

### 3. Gold Notebook

```text
03_Gold_Transform
```

Creates:

```text
gold_daily_revenue

gold_top10_sku
```

Functions:

- Daily revenue aggregation by status
- Top 10 SKU analysis using Spark SQL

---

## Pipeline Execution

Create a Data Factory Pipeline and execute notebooks in sequence:

```text
01_Bronze_Load
        ↓
02_Silver_Transform
        ↓
03_Gold_Transform
```

Trigger Type:

- Manual Trigger
- Scheduled Trigger

---

## Validation Checks

### Bronze Layer Validation

```python
spark.table("bronze_orders").show()

spark.table("bronze_events").show()
```

---

### Silver Layer Validation

Check duplicate removal:

```python
from pyspark.sql.functions import count

spark.table("silver_orders") \
.groupBy("order_id") \
.count() \
.filter("count > 1") \
.show()
```

Expected Result:

```text
No Records
```

---

Check quarantined records:

```python
spark.table(
    "silver_quarantine_orders"
).groupBy(
    "reason"
).count().show()
```

Expected Reasons:

- Invalid Amount
- Missing Customer
- Missing Order Timestamp

---

### Gold Layer Validation

Daily Revenue:

```python
spark.table(
    "gold_daily_revenue"
).show()
```

Top 10 SKUs:

```python
spark.table(
    "gold_top10_sku"
).show()
```

---

## Expected Outputs

### Bronze Tables

```text
bronze_orders
bronze_events
```

### Silver Tables

```text
silver_orders
silver_events
silver_quarantine_orders
```

### Gold Tables

```text
gold_daily_revenue
gold_top10_sku
```

---

## Key Features Implemented

✅ Load timestamp and source tracking

✅ Delta Lake tables

✅ Duplicate removal using Window Functions

✅ Data quality validation

✅ Quarantine table for bad records

✅ Nested JSON array explosion

✅ DataFrame API transformations

✅ Spark SQL transformations

✅ Top 10 SKU ranking using Window Functions

✅ Medallion Architecture (Bronze, Silver, Gold)

---

## Author

Sachin D.

Microsoft Fabric | PySpark | Data Engineering
