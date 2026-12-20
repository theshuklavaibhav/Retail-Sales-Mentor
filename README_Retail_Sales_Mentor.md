# Retail Sales Data Engineering Pipeline

**Stack:** Azure Data Factory (ADF), Azure Data Lake Storage Gen2 (ADLS
Gen2), Azure Databricks\
**Data:** Synthetic Customers, Products, Sales Batch 1 and Sales Batch 2
CSV files\
**Databricks catalog:** `retail_sales_mentor`

## 1. Overview

This project ingests retail customer, product and sales CSV files into
ADLS Gen2 using ADF, then processes them in Databricks through Bronze,
Silver and Gold layers. Bronze preserves raw records and ingestion
metadata. Silver standardizes and validates records, selects the latest
valid version of each SaleID, calculates sale amounts and stores
rejected sales separately. Gold provides reporting aggregates.

## 2. Architecture

See [architecture.png](architecture.png) for the visual architecture
diagram.

**Flow:** CSV sources → ADF Copy Activity → ADLS Gen2 landing →
Databricks Bronze → Silver → Gold.

The implementation uses the separate private container
`retail-sales-mentor` and catalog `retail_sales_mentor`. Existing Retail
Orders Lakehouse resources are outside this project and must remain
untouched.

## 3. Resources

  Component             Resource
  --------------------- ----------------------------
  Resource group        `rg-retail-project`
  Storage account       `stretailproject`
  Data Factory          `adf-retail-project-vs`
  ADLS container        `retail-sales-mentor`
  Databricks catalog    `retail_sales_mentor`
  Schemas               `bronze`, `silver`, `gold`
  Bronze notebook       `01_Bronze_Ingestion`
  Silver notebook       `nb-mentor-silver`
  Gold notebook         `nb-mentor-gold`
  Validation notebook   `nb-mentor-validation`

Update these names if the final workspace uses different names.

## 4. Source and ADLS folder structure

Four files are retained by entity and processing date:

``` text
retail-sales-mentor/
├── source/
│   ├── customers/processing_date=2026-12-01/Customers.csv
│   ├── products/processing_date=2026-12-01/Products.csv
│   └── sales/
│       ├── processing_date=2026-12-01/Sales.csv   # Batch 1
│       └── processing_date=2026-12-02/Sales.csv   # Batch 2
└── landing/
    ├── customers/processing_date=2026-12-01/Customers.csv
    ├── products/processing_date=2026-12-01/Products.csv
    └── sales/
        ├── processing_date=2026-12-01/Sales.csv   # Batch 1
        └── processing_date=2026-12-02/Sales.csv   # Batch 2
```

ADF Copy Activity copies the four files from `source/` to `landing/`.
The landing files and a successful ADF run were shown during project
validation. Record the exact linked service, dataset and pipeline names
from the ADF workspace. The mentor brief asks for a reusable pipeline
with parameterized source and destination paths: document the actual
parameter names and values if configured; if paths are fixed, state that
clearly and list parameterization as a future improvement. Do not claim
ADF triggers Databricks unless that integration is configured and
demonstrated.

## 5. Databricks layers

All tables are under catalog `retail_sales_mentor`.

### Bronze --- raw history

-   `retail_sales_mentor.bronze.customers`
-   `retail_sales_mentor.bronze.products`
-   `retail_sales_mentor.bronze.sales`

Bronze retains raw ingested rows, including duplicate and invalid sales,
and adds ingestion metadata such as `ingest_ts`, `batch_id` and
`source_file`.

### Silver --- clean and validated data

-   `retail_sales_mentor.silver.customers`
-   `retail_sales_mentor.silver.products`
-   `retail_sales_mentor.silver.sales`
-   `retail_sales_mentor.silver.rejected_sales`

Rules applied:

  -----------------------------------------------------------------------
  Rule                                Behavior
  ----------------------------------- -----------------------------------
  Text fields                         Trim surrounding whitespace

  Dates                               Convert to date types

  Quantity                            Cast to integer; reject
                                      missing/invalid or non-positive
                                      values

  UnitPrice                           Cast to decimal

  CustomerID / ProductID              Reject missing or unknown keys

  Duplicate SaleID                    Collapse identical duplicates;
                                      select latest valid record

  Existing SaleID                     Newest `ModifiedDate` is selected
                                      from Bronze history

  SaleAmount                          `Quantity × UnitPrice`

  Invalid sales                       Store in `rejected_sales` with a
                                      rejection reason
  -----------------------------------------------------------------------

**Implementation note:** The current Silver notebook rebuilds its output
tables from Bronze using overwrite writes. It does not implement Delta
`MERGE`. This provides repeatable final-state results for the supplied
data, but is not a transactional incremental MERGE. For conflicting
records with equal `ModifiedDate`, document the deterministic
tie-breaker actually present in the notebook.

### Gold --- business reporting

  -------------------------------------------------------------------------------
  Table                                       Purpose
  ------------------------------------------- -----------------------------------
  `retail_sales_mentor.gold.daily_sales`      Revenue and transaction count by
                                              sale date

  `retail_sales_mentor.gold.customer_sales`   Spending and transaction count per
                                              customer

  `retail_sales_mentor.gold.category_sales`   Quantity and revenue by category

  `retail_sales_mentor.gold.top_products`     Top three products by total revenue
  -------------------------------------------------------------------------------

Gold is rebuilt from Silver on reruns, replacing aggregate output rather
than appending duplicate aggregates.

## 6. Incremental processing and replay

-   **Batch 1:** Establishes the initial sales records.
-   **Batch 2:** Updates `S002` from quantity 2 to 4 with a newer
    `ModifiedDate`; inserts `S006` and `S007`; includes an identical
    duplicate `S007`; and includes invalid rows `S008` (unknown
    customer), `S009` (negative quantity) and `S010` (missing customer).
-   **Replay:** The Bronze notebook checks batch identity and skips a
    batch already ingested. Silver and Gold are then rebuilt from the
    retained Bronze history.

The observed replay validation showed the same Silver and Gold table row
counts. This is a simple replay strategy for this assignment, not a
general exactly-once ingestion guarantee. A new correction should be
retained as a distinct batch in Bronze.

### Recovery if Silver fails

Keep Bronze unchanged, inspect the failed notebook cell and error,
correct the transformation, rerun Silver from Bronze, then rerun Gold.
Bronze is the retained raw recovery source. Do not delete Bronze records
during recovery.

## 7. Validation evidence

The Databricks validation screenshot showed these row counts:

  Table                       Observed rows
  ------------------------- ---------------
  `bronze.customers`                      4
  `bronze.products`                       4
  `bronze.sales`                         12
  `silver.customers`                      4
  `silver.products`                       4
  `silver.sales`                          7
  `silver.rejected_sales`                 3
  `gold.daily_sales`                      2
  `gold.customer_sales`                   4
  `gold.category_sales`                   2
  `gold.top_products`                     3

The top-products output screenshot showed Laptop (50,000), Monitor
(24,000) and Keyboard (4,500).

### Expected business totals

The following are expected values calculated from the mentor brief's
sample data. Capture the aggregate query output in Databricks before
describing these totals as independently verified.

  Metric                    Expected
  ----------------------- ----------
  Valid transactions               7
  Total quantity                  13
  Total revenue               82,000
  Revenue on 2026-12-01       67,000
  Revenue on 2026-12-02       15,000
  Electronics revenue         74,000
  Accessories revenue          8,000

Expected customer spend: C001 Rahul 63,500 (3 transactions); C002 Priya
2,000 (1); C003 Amit 15,000 (2); C004 Sneha 1,500 (1).

Suggested final checks:

``` sql
SELECT SUM(TotalRevenue) AS total_revenue,
       SUM(TransactionCount) AS total_transactions
FROM retail_sales_mentor.gold.daily_sales;

SELECT SUM(TotalQuantity) AS total_quantity,
       SUM(TotalRevenue) AS total_revenue
FROM retail_sales_mentor.gold.category_sales;

SELECT * FROM retail_sales_mentor.gold.top_products
ORDER BY TotalRevenue DESC;
```

## 8. Assumptions and limitations

1.  Product prices remain unchanged, as specified in the assignment.
2.  An empty CSV field represents `NULL`.
3.  Sale and modification dates are interpreted as date values.
4.  A valid sale requires a SaleID, known customer and product keys, and
    a positive integer quantity.
5.  The newest `ModifiedDate` wins when valid versions of the same
    SaleID exist.
6.  Same-timestamp conflicts need a deterministic tie-breaker; state the
    exact rule used by the notebook.
7.  Silver and Gold are rebuilt from retained upstream data on reruns;
    no Delta `MERGE` is claimed.
8.  Automated ADF-to-Databricks triggering is not claimed unless
    configured and demonstrated.
9.  The data is synthetic. Never commit storage keys, passwords, tokens
    or connection secrets.
10. Report environment restrictions and integrations that were not
    demonstrated as limitations, not as completed capabilities.

## 9. Run instructions

1.  Confirm the four CSV files exist under the private container's
    `source/` paths.
2.  Run the ADF Copy Activity and confirm all four files appear under
    `landing/`.
3.  In Databricks, select catalog `retail_sales_mentor`.
4.  Run `01_Bronze_Ingestion`.
5.  Run `nb-mentor-silver`.
6.  Run `nb-mentor-gold`.
7.  Run `nb-mentor-validation`; capture row counts and aggregate
    outputs.
8.  For replay, rerun with the same stable batch identifiers; confirm
    the ingestion guard skips already-ingested batches and Silver/Gold
    results remain unchanged.

Use the exact paths and notebook names in your workspace. Do not expose
credentials in screenshots.

## 10. Submission checklist

-   [ ] This README and `architecture.png`
-   [ ] Customers, Products, Sales Batch 1 and Sales Batch 2 CSV files
-   [ ] ADF linked service, datasets, pipeline screenshots or exported
    JSON
-   [ ] Successful ADF Monitor run screenshot
-   [ ] ADLS source and landing folder screenshots
-   [ ] Bronze, Silver, Gold and Validation notebooks
-   [ ] Bronze/Silver/Gold output screenshots
-   [ ] Initial, incremental and replay validation evidence
-   [ ] Design decisions, assumptions, limitations and recovery notes

## 11. Demo preparation

The mentor brief suggests 30 minutes: architecture/design (5), ADF/ADLS
(5), Databricks transformations (5), incremental/replay (5), live
requirement change (7), feedback (3).

Be prepared to explain why Bronze retains raw history, how Silver
rejects invalid records and chooses the latest SaleID, how Gold
aggregates Silver, how replay works in this implementation, and how you
would recover after a Silver failure.

------------------------------------------------------------------------

Prepared from the mentor assignment brief and project
details/screenshots supplied in the conversation. Verify
workspace-specific names and any pipeline parameterization before
submission.
