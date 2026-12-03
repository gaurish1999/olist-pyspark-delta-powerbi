# Olist E-Commerce Analytics: PySpark, Delta Lake & Power BI

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.2.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.4.0-00ADD4)
![Power BI](https://img.shields.io/badge/Power_BI-dashboard-F2C811?logo=powerbi&logoColor=black)
![Status](https://img.shields.io/badge/status-complete-brightgreen)

An end-to-end data analytics project built on a real-world e-commerce dataset. Raw CSVs are ingested, cleaned, modeled, aggregated and forecast with **PySpark**, stored in a **Delta Lake** medallion architecture (Bronze, Silver, Gold), and delivered through a six-page **Power BI** report with KPIs, an RFM customer segmentation, a revenue forecast and an interactive what-if scenario planner.

> **Transparency note:** this project was built in collaboration with an AI assistant (Claude, by Anthropic). See [AI-Assisted Development Disclosure](#ai-assisted-development-disclosure) for exactly what that means.

![Dashboard home page](docs/images/01_home.png)

---

## Table of Contents

- [Project Status](#project-status)
- [Business Scenario & Goals](#business-scenario--goals)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Dataset](#dataset)
- [Repository Structure](#repository-structure)
- [Pipeline Walkthrough](#pipeline-walkthrough)
- [Data Model](#data-model)
- [Forecasting Approach](#forecasting-approach)
- [Power BI Dashboard](#power-bi-dashboard)
- [Key Findings](#key-findings)
- [Data Quality & Validation](#data-quality--validation)
- [Getting Started](#getting-started)
- [Design Decisions](#design-decisions)
- [Known Limitations](#known-limitations)
- [Possible Next Steps](#possible-next-steps)
- [Environment Troubleshooting Notes](#environment-troubleshooting-notes)
- [AI-Assisted Development Disclosure](#ai-assisted-development-disclosure)
- [Glossary](#glossary)
- [Disclaimers](#disclaimers)
- [License & Attribution](#license--attribution)
- [Author](#author)

---

## Project Status

| Phase | Description | Status |
|---|---|---|
| 0 | Environment setup (PySpark + Delta Spark) | ✅ Complete |
| 1 | Bronze layer: raw ingestion with explicit schemas | ✅ Complete |
| 2 | Silver layer: cleaning and transformation | ✅ Complete |
| 3 | Silver model: star schema (fact + dimensions) | ✅ Complete |
| 4 | Gold layer: business KPI aggregates and RFM segments | ✅ Complete |
| 5 | Forecasting (Holt-Winters) | ✅ Complete |
| 6 | What-if analysis (Power BI scenario planner) | ✅ Complete |
| 7 | Power BI dashboard and storytelling | ✅ Complete |

## Business Scenario & Goals

The project simulates the work of a data analyst at an online marketplace. The questions the pipeline and dashboard are designed to answer:

- How is revenue trending over time, and what might the next few months look like?
- Which product categories and customer regions drive revenue?
- Does delivery speed relate to customer review scores?
- Which sellers perform best, and how are customers segmented by value and engagement?
- How would a change in order volume or order value move the forecast?

The goal is to demonstrate a complete analytics workflow across several tools: data modeling, cleaning, transformation, storage, linking, KPI design, forecasting, what-if analysis, dashboarding and storytelling.

## Architecture

```mermaid
flowchart LR
    A["Olist CSVs (9 files)"] --> B["Bronze: raw Delta tables"]
    B --> C["Silver: cleaned Delta tables"]
    C --> D["Silver model: fact and dimension tables"]
    D --> E["Gold: KPI and RFM tables"]
    E --> F["Forecast notebook (Holt-Winters)"]
    F --> G["gold_revenue_forecast"]
    E --> H["Power BI report"]
    G --> H
```

The project follows the **medallion architecture**:

| Layer | Purpose | Location |
|---|---|---|
| Bronze | Raw data exactly as received, now versioned in Delta format | `delta/bronze/` |
| Silver | Cleaned, typed and standardized tables, plus the linked star schema | `delta/silver/` |
| Gold | Business-ready aggregates that Power BI reads directly | `delta/gold/` |

## Tech Stack

| Tool | Version | Role |
|---|---|---|
| Python | 3.11 | Notebook language |
| PySpark | 4.2.0 | Distributed data processing |
| Delta Lake (`delta-spark`) | 4.4.0 | ACID storage layer for every pipeline stage |
| pandas / statsmodels | latest at install time | Forecasting step (small time series) |
| Jupyter Notebook | n/a | Development environment |
| Power BI Desktop | n/a | Dashboards, visualization, what-if analysis |
| Conda (Anaconda) | n/a | Environment management (`pyspark-env`) |
| Git / GitHub | n/a | Version control |

Developed and tested on **Windows 11** with Spark running in local mode on a single machine.

## Dataset

**Brazilian E-Commerce Public Dataset by Olist**, available on Kaggle: <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>

It contains roughly 100,000 anonymized orders placed between 2016 and 2018 across several Brazilian marketplaces, split across 9 relational tables:

| Table | Contents |
|---|---|
| `olist_orders_dataset` | One row per order, with status and key timestamps |
| `olist_order_items_dataset` | One row per product line item within an order |
| `olist_order_payments_dataset` | Payment records per order |
| `olist_order_reviews_dataset` | Customer review scores and comments |
| `olist_customers_dataset` | Customer identifiers and location |
| `olist_sellers_dataset` | Seller identifiers and location |
| `olist_products_dataset` | Product category and physical attributes |
| `olist_geolocation_dataset` | Zip-code prefix to latitude/longitude mapping |
| `product_category_name_translation` | Portuguese to English category names |

**The raw data is not included in this repository.** Download it from Kaggle (a free account is required). The dataset is published under **CC BY-NC-SA 4.0**; see [License & Attribution](#license--attribution).

## Repository Structure

```
.
├── data/
│   └── raw/                         # Olist CSVs (download separately, not committed)
├── delta/                           # Generated by the notebooks (not committed)
│   ├── bronze/
│   ├── silver/                      # includes fact_order_items and dim_* tables
│   └── gold/
├── notebooks/
│   ├── spark_utils.py               # Shared SparkSession + Delta helper
│   ├── 01_bronze_ingestion.ipynb
│   ├── 02_silver_cleaning.ipynb
│   ├── 03_silver_linking_model.ipynb
│   ├── 04_gold_kpis.ipynb
│   └── 05_forecasting.ipynb
├── powerbi/
│   └── olist_ecommerce_analytics_dashboard.pbix
├── docs/
│   └── images/                      # Dashboard screenshots used in this README
├── environment.yml                  # Conda environment definition
├── LICENSE                          # MIT license for the code
├── .gitignore
└── README.md
```

Each notebook reads from the previous layer's Delta tables and writes its own output, so stages can be re-run independently.

## Pipeline Walkthrough

### Shared helper: `spark_utils.py`
A single `get_spark_session(app_name)` function builds a SparkSession with Delta Lake's SQL extension and catalog enabled (using `configure_spark_with_delta_pip`). Every notebook imports it instead of repeating the setup.

### 01. Bronze ingestion
- Reads all 9 CSVs with **explicit schemas** (no `inferSchema`), which avoids an extra file scan and prevents type-guessing errors such as zip-code prefixes losing leading zeros.
- Writes each table, untouched, to `delta/bronze/<table_name>`.
- Reads one table back as a sanity check.

### 02. Silver cleaning

| Table | Cleaning applied |
|---|---|
| Customers, sellers | Trimmed and title-cased city names; exact duplicate rows removed |
| Geolocation | Standardized city names; collapsed to one row per zip prefix using averaged latitude/longitude |
| Order items, payments | Checked for negative price, freight and payment values (reported, not silently dropped) |
| Reviews | Added a `has_comment` flag, since most reviews contain a score only |
| Orders | Added `is_delivered` and `delivery_days` (null where an order was never delivered) |
| Products | Joined the English category translation; missing categories filled with `unknown` |
| Category translation | Passed through unchanged |

### 03. Silver linking and modeling
Builds the star schema described in [Data Model](#data-model). Payments and reviews are **aggregated to one row per order before joining**, so the fact table does not fan out. The notebook checks that `fact_order_items` has exactly the same row count as the source `order_items` table.

### 04. Gold KPIs
Builds the aggregate tables listed below. "Revenue" in this project means item `price` only, excluding freight.

| Gold table | Grain | Key metrics |
|---|---|---|
| `gold_monthly_revenue` | Year / month | Total revenue, order count, average order value |
| `gold_revenue_by_category` | Product category | Total revenue, order count |
| `gold_revenue_by_region` | Customer state | Total revenue, order count |
| `gold_delivery_by_category` | Product category | Average delivery days, average review score, order count |
| `gold_delivery_by_region` | Customer state | Average delivery days, average review score, order count |
| `gold_seller_performance` | Seller | Total revenue, order count, average review score |
| `gold_rfm_segments` | Customer (unique person) | Recency, frequency, monetary value, R/F/M scores, segment |
| `gold_revenue_forecast` (from notebook 05) | Month | Actual revenue, forecast, lower and upper bounds |

**RFM segmentation** groups customers by `customer_unique_id` (the same person across orders, not the per-order `customer_id`). Recency is measured against the latest order date in the dataset, since the data is historical.

- **Recency and monetary value** are scored 1 to 4 using `ntile(4)` quartiles (4 is best).
- **Frequency** is scored from the actual order count (1 order = 1, 2 = 2, 3 = 3, 4 or more = 4). Quartiles are not used here because about 97% of customers placed exactly one order, and `ntile` splits tied values arbitrarily, which would have put one-time buyers into the top segments. See [Data Quality & Validation](#data-quality--validation).
- A rule table then assigns the segment: **Champions** (R, F and M scores all 4), **Loyal Customers** (F and M scores of 3 or more), **At Risk** (recency score 2 or less with F or M of 3 or more), **Lost** (all three scores 2 or less) and **New / Low Engagement** (everyone else).
- Because repeat purchases are so rare, **At Risk** here mostly means older, higher-spending customers who bought once and have not returned, not lapsed loyal customers.

A rule table was chosen over a clustering model because it is easier to explain and audit.

### 05. Forecasting
See [Forecasting Approach](#forecasting-approach). Output: `gold_revenue_forecast`.

## Data Model

A star schema, written to `delta/silver/`:

| Table | Type | Description |
|---|---|---|
| `fact_order_items` | Fact | One row per order line item, with order status, delivery fields, order-level payment total and order-level review score |
| `dim_customers` | Dimension | Customers with latitude/longitude from the geolocation table |
| `dim_sellers` | Dimension | Sellers with latitude/longitude from the geolocation table |
| `dim_products` | Dimension | Products with English category name and physical attributes |
| `dim_date` | Dimension | Generated calendar covering the full order date range (year, month, quarter, day of week, weekend flag) |

## Forecasting Approach

The forecast projects monthly revenue six months beyond the last observed month.

- **Model:** Holt-Winters exponential smoothing (`statsmodels`) with an additive trend.
- **No seasonal component:** with under two years of clean history, there are not enough yearly cycles to estimate seasonality reliably, and forcing one would fit noise.
- **Trimming of unstable months:** months below an order-count threshold (`MIN_ORDER_COUNT`, default 50) are excluded, and the series is then trimmed to start after the last internal gap. The earliest months (late 2016) had abnormally low or missing order volume, which left a hole in the series that otherwise made the model fit fail. The resulting clean series covers **January 2017 to August 2018 (20 months)**.
- **Uncertainty range:** 1,000 simulated future paths; the 10th and 90th percentiles form an 80% range around the mean forecast.
- **Why pandas here:** the monthly series is tiny, forecasting a single series does not need distributed compute, and PySpark has no built-in forecasting library. The result is written back to Delta so Power BI reads it like any other Gold table.

`gold_revenue_forecast` contains one row per month with `total_revenue` (actuals), `forecast_revenue`, `lower_bound`, `upper_bound`, and an `is_forecast` flag.

**Result:** a baseline of about **R$4.79M** over September 2018 to February 2019, drifting from roughly R$0.87M to R$0.73M per month, with a wide uncertainty range. The model extrapolates a gentle downward trend from a short, plateauing history, so treat it as an illustration of the method, not a prediction.

## Power BI Dashboard

Power BI Desktop connects directly to the Gold Delta tables using the native `DeltaLake.Table` Power Query function, with a single parameter (`GoldBaseParameter`) holding the base path to `delta/gold/`. Reading through the Delta transaction log avoids picking up stale parquet files left behind by `overwrite` writes, which a plain folder or Parquet connector would include.

**Model relationships:** the two category tables are linked to each other, the two region tables are linked to each other, and monthly revenue is linked to the forecast table on a month-start date. The seller and RFM tables are standalone by design.

### Pages

**1. Home**: headline cards (total revenue, top state's share of revenue, share of customers who bought only once, baseline forecast for the next six months), a pipeline overview and page navigation.

![Home](docs/images/01_home.png)

**2. Executive overview**: KPI cards (revenue, orders, average order value, average review score), the monthly orders and revenue trend (January 2017 to August 2018) and the top five categories.

![Executive overview](docs/images/02_executive_overview.png)

**3. Revenue sources**: the top ten product categories and the top ten customer states by revenue, with share-of-total measures.

![Revenue sources](docs/images/03_revenue_sources.png)

**4. Delivery vs. satisfaction**: scatter plots of average delivery days against average review score, by state and by category, with trend lines.

![Delivery vs. satisfaction](docs/images/04_delivery_satisfaction.png)

**5. Customers, sellers & forecast**: RFM segments (share of customers vs. share of spend), the top ten sellers by revenue and the actual-vs-forecast revenue chart with its uncertainty range.

![Customers, sellers and forecast](docs/images/05_customers_sellers_forecast.png)

**6. Scenario planner**: two sliders (order volume change and average order value change, each from -20% to +20%) that scale the baseline forecast, showing baseline vs. scenario revenue and the difference.

![Scenario planner](docs/images/06_scenario_planner.png)

### Key measures

| Measure | Definition |
|---|---|
| Total Revenue | Sum of monthly item revenue (excludes freight) |
| Total Orders | Sum of monthly distinct-order counts |
| Avg Order Value | Total revenue divided by total orders |
| Avg Review Score | Order-weighted average of per-state average scores (an approximation) |
| Avg Delivery Days | Order-weighted average of per-state average delivery days (an approximation) |
| Top State Share % | Largest single state's revenue divided by total revenue |
| One-Time Buyer Share | Customers with exactly one order divided by all customers |
| Baseline Forecast Revenue | Sum of forecast revenue over forecast months only |
| Scenario Forecast Revenue | Baseline x (1 + volume change) x (1 + order value change) |

Because revenue equals orders times average order value, the two scenario effects compound: +10% on both gives +21%, not +20%.

## Key Findings

These describe the 2016 to 2018 Olist snapshot. Figures are rounded as shown on the dashboard.

- **Scale:** about R$13.59M in item revenue across roughly 99K orders, an average order value of about R$137.75 and an average review score of about 4.03.
- **Growth, then a plateau:** monthly revenue rose from about R$0.1M in January 2017 to roughly R$1.0M by late 2017, then held at about R$0.85M to R$1.0M through 2018.
- **Geographic concentration:** São Paulo accounts for about 38% of revenue, and the top three states (São Paulo, Rio de Janeiro, Minas Gerais) for about 63%.
- **Category mix:** the top ten categories generate about 62% of revenue, led by health and beauty (about R$1.26M).
- **Delivery and satisfaction:** across states, slower delivery tends to go with lower review scores, though the pattern is noisy. Across categories, delivery times barely differ (mostly 10 to 14 days), with office furniture a slow, low-scoring outlier. This is an association, not proof of cause.
- **Customers rarely return:** about 97% of customers bought only once. Champions and Loyal Customers together are about 0.24% of customers and about 0.76% of spend, while At Risk customers are about 24% of customers but about 40% of spend.
- **Scenario example:** +5% order volume and +2.5% average order value lifts the six-month baseline from about R$4.79M to about R$5.15M (+7.6%).

## Data Quality & Validation

Checks run during the build, and problems found along the way:

- **No join fan-out:** `fact_order_items` has exactly the same row count as the source `order_items` table.
- **Date coverage:** `dim_date` spans the full 2016 to 2018 order date range.
- **Negative values:** price, freight and payment values were checked for negatives and reported rather than dropped.
- **Revenue reconciliation:** total revenue was cross-checked across the monthly, category and state tables in Power BI.
- **Flaw found and fixed in RFM scoring:** the first version scored frequency with `ntile(4)`. Checking the segment output against the data showed that tied one-order customers were being spread across all four frequency scores and landing in the top segments. Frequency is now scored from actual order counts, and Champions and Loyal Customers shrank to the tiny groups they should be.
- **Forecast issues found and fixed:** the model first failed because the series had no explicit monthly frequency, and later returned NaN values because a mid-series gap (very low order volume in late 2016) had been introduced by the order-count filter. The notebook now sets an explicit monthly frequency and trims the series to start after any gap.

## Getting Started

### Prerequisites
- Anaconda or Miniconda
- Java (JDK 17 or later, per the Apache Spark 4.x requirements)
- Power BI Desktop (November 2023 release or later, for `DeltaLake.Table`)
- A free Kaggle account to download the dataset

### Setup

```bash
# Create the conda environment from the definition file in this repo
conda env create -f environment.yml

# Activate the environment
conda activate pyspark-env

# Download and unzip the Olist dataset into data/raw (requires Kaggle API credentials)
kaggle datasets download -d olistbr/brazilian-ecommerce -p data/raw --unzip
```

*(Lines starting with `#` are comments. Skip them if pasting into Windows Command Prompt.)* The environment file was written from the package list used in this project and has not been tested from scratch on a clean machine. If it fails, the key requirement is `pyspark==4.2.0` with `delta-spark==4.4.0` on Python 3.11.

### Run the pipeline

```bash
# From the project root, with the environment active, start Jupyter
jupyter notebook
```

Run the notebooks in `notebooks/` in order, each from top to bottom:

1. `01_bronze_ingestion.ipynb`
2. `02_silver_cleaning.ipynb`
3. `03_silver_linking_model.ipynb`
4. `04_gold_kpis.ipynb`
5. `05_forecasting.ipynb`

Notebook paths are relative to `notebooks/` (for example `../data/raw` and `../delta/bronze`), so keep the folder layout shown above.

### Open the Power BI report
1. Open `powerbi/olist_ecommerce_analytics_dashboard.pbix` in Power BI Desktop. The report opens with its data already loaded.
2. To point it at your own pipeline output, go to **Home → Transform data → Manage parameters** and set `GoldBaseParameter` to the absolute path of your `delta/gold/` folder, then click **Refresh**.

Each Gold table is loaded with a query of this form:

```
let
    // Open the folder of one Delta table (the folder containing its _delta_log subfolder)
    Source = Folder.Contents(GoldBaseParameter & "\gold_monthly_revenue"),
    // Read the table through the Delta transaction log (current version only)
    ToDelta = DeltaLake.Table(Source)
in
    ToDelta
```

## Design Decisions

- **Explicit schemas over schema inference:** faster, safer, and serves as documentation of the data model.
- **Medallion layers with one notebook per stage:** stages can be re-run independently and are decoupled through Delta tables rather than shared in-memory state.
- **Aggregate before joining:** payments and reviews are reduced to order grain before joining to line items, to prevent row fan-out and inflated revenue.
- **Flag, don't drop:** legitimate nulls (undelivered orders, reviews without comments) are kept and flagged rather than removed or fabricated.
- **Rule-based RFM segments:** transparent and easy to explain.
- **Forecasting in Python, what-if in Power BI:** forecasting benefits from a documented, tunable model; what-if scenarios are interactive by nature and belong in the BI tool.
- **Pre-aggregated Gold tables kept as designed:** the project's focus is the end-to-end pipeline, so the seller and RFM tables are intentionally all-time views and do not respond to date slicers.
- **Honest labelling on the dashboard:** footnotes state the scope of each view (all-time vs. filtered), the weighting of trend lines and the limits of the forecast.

## Known Limitations

- **Local, single-machine Spark.** The project demonstrates the patterns, not cluster-scale performance. There is no orchestration, scheduling, incremental loading or automated test suite; tables are rebuilt with `overwrite`.
- **Historical data (2016 to 2018).** RFM recency is relative to the dataset's last order date, not today.
- **Revenue excludes freight.** Order-level payment totals are repeated across the line items of an order in `fact_order_items`, so they should not be summed directly from that table. RFM spend uses payment values (including freight), so use its shares, not its amounts.
- **Approximate dashboard averages.** The Avg Review Score and Avg Delivery Days cards are order-weighted averages of pre-aggregated per-state figures, not recomputed from raw orders.
- **Light city-name standardization.** Trimming and title-casing do not fix accent or spelling variants.
- **Geolocation is approximate.** Coordinates are averaged per zip-code prefix.
- **Short forecasting history.** Twenty clean months give a wide uncertainty range and no seasonality. The forecast is illustrative and not suitable for real business decisions.
- **Scenario planner is illustrative.** It scales the baseline forecast uniformly and does not model how volume or prices would respond to each other; the forecast's uncertainty range is not shown.
- **Trend lines on the delivery page** give every state or category equal weight regardless of order volume, and the category line is driven largely by one outlier (office furniture).
- **Date slicers only affect time-based visuals.** The seller and RFM views are all-time by design.

## Possible Next Steps

- Rebuild the seller and RFM tables at a time grain so they respond to date filters
- Add incremental loading (Delta `MERGE`) and orchestration
- Add automated data-quality tests
- Re-estimate the forecast with more history, including seasonality, and weight the delivery trend lines by order volume
- Join the companion Olist marketing funnel dataset for marketing KPIs

## Environment Troubleshooting Notes

Documented for anyone reproducing this on Windows 11:

- **numpy/pandas import blocked by Smart App Control.** Importing numpy failed with `An Application Control policy has blocked this file`, caused by Windows 11 Smart App Control blocking an unsigned math-library DLL (`libcblas.dll`). The author resolved it by turning Smart App Control off. **Caution:** disabling Smart App Control is a security trade-off and, per Microsoft's design, cannot be re-enabled without reinstalling Windows. A less drastic option, installing numpy and pandas from the Anaconda `defaults` channel (MKL-backed builds), was suggested but not tested by the author.
- **`DeltaLake.Table` requires a recent Power BI Desktop** (November 2023 or later).

## AI-Assisted Development Disclosure

This project was built in collaboration with **Claude**, an AI assistant developed by Anthropic, used through the claude.ai chat interface. In the interest of transparency, here is how the work was shared.

**Claude assisted with:**
- Recommending the dataset and the overall pipeline and medallion architecture
- Writing the code for `spark_utils.py` and all five notebooks, including the line-by-line comments
- Proposing cleaning rules, the star schema design, KPI definitions, the RFM scoring logic and the forecasting approach
- Diagnosing errors encountered along the way (statsmodels date-index and series-gap issues, the Windows Smart App Control block, Git authentication)
- Guidance on connecting Power BI to Delta tables, the dashboard page structure, DAX measures and the scenario planner design
- Drafting this README, the `LICENSE` file, `environment.yml` and `.gitignore`

**The author:**
- Defined the project's goals and scope and chose the technology stack
- Set up the local environment, ran every notebook on their own machine, and checked outputs at each stage
- Made the project decisions, including the dataset choice, keeping forecasting in Python while building the what-if scenario in Power BI, keeping the Gold tables as pre-aggregated views, and limiting the project to a single what-if scenario
- Built the Power BI report, checked its figures against the pipeline output, and published the repository

**Where checking the work mattered:**
- Validation against the data caught a flaw in AI-generated RFM scoring logic (frequency quartiles splitting tied one-order customers), which was then corrected.
- Forecasting code needed fixes after running into real data issues.
- Some AI guidance about Power BI menus and formatting options did not match the software and had to be corrected during the build.

**Please keep in mind:**
- AI-generated code can contain mistakes. The code here was validated by running it locally and inspecting outputs, but it has not been independently audited and has no formal test suite. Review it before reusing it.
- External facts about tools (version compatibility, Power BI features) were checked against public documentation at the time of writing and may change.
- The AI does not retain this project between conversations on its own; continuity came from the author sharing results and context.

## Glossary

| Term | Meaning |
|---|---|
| **AOV** | Average order value: revenue divided by number of orders |
| **RFM** | Recency, Frequency, Monetary value: a customer segmentation method based on how recently, how often and how much a customer buys |
| **Medallion architecture** | A layered data design (Bronze raw, Silver cleaned, Gold business-ready) |
| **Delta Lake** | A storage layer that adds transactions, versioning and time travel on top of Parquet files |
| **Star schema** | A model with a central fact table linked to descriptive dimension tables |
| **Holt-Winters** | An exponential smoothing method for forecasting a time series with trend and, optionally, seasonality |
| **DAX** | The formula language used for measures and calculated columns in Power BI |
| **What-if analysis** | Changing assumptions (here, order volume and order value) to see their effect on an outcome |

## Disclaimers

- This project is for **educational and portfolio purposes only**. Nothing here is business, financial or investment advice, and the forecast and scenario figures should not be used for real decisions.
- The dataset is a public, anonymized sample provided by Olist. Findings describe this sample and may not generalize to any real business.
- This project is **not affiliated with, sponsored by, or endorsed by** Olist, Kaggle, Anthropic, Microsoft, the Apache Software Foundation, or the Delta Lake project. All product names and trademarks belong to their respective owners.

## License & Attribution

- **Code** (notebooks, `spark_utils.py`, `environment.yml`): MIT License, see [LICENSE](LICENSE).
- **Dataset:** Olist, *Brazilian E-Commerce Public Dataset by Olist*, Kaggle, <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>, licensed under **CC BY-NC-SA 4.0** (Attribution-NonCommercial-ShareAlike). The raw data is not redistributed in this repository.
- **Data-derived material:** the Power BI report in `powerbi/` embeds aggregated tables derived from the dataset (including customer-level and seller-level rows keyed by the dataset's anonymized IDs), and the screenshots in `docs/images/` show those figures. These are shared under **CC BY-NC-SA 4.0** as well: attribution to Olist is required, use is non-commercial, and derivatives should carry the same license.
- This is a good-faith summary, not legal advice. Check the dataset page for the full license terms.
- **Tools:** [Apache Spark](https://spark.apache.org/), [Delta Lake](https://delta.io/), [statsmodels](https://www.statsmodels.org/), [Microsoft Power BI](https://powerbi.microsoft.com/).

## Author

**Gaurish**
[LinkedIn](https://www.linkedin.com/in/gaurish-gaurish-06705b202/) · [GitHub](https://github.com/gaurish1999)

*Feedback and suggestions are welcome via issues or pull requests.*
