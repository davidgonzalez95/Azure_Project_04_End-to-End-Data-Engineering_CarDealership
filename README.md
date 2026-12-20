# Azure End-to-End Data Engineering CarDealership Project

## Table of Contents

1. [Project Description](#project-description)
2. [Technical Components](#technical-components)
3. [Data Architecture](#data-architecture)
4. [Repository Structure](#repository-structure)
5. [Source: Azure SQL Database](#source-azure-sql-database)
6. [Azure Data Factory (Incremental Ingestion)](#azure-data-factory-incremental-ingestion)
7. [Azure Databricks (Silver and Gold)](#azure-databricks-silver-and-gold)
8. [Testing and Data Quality](#testing-and-data-quality)
9. [Power BI](#power-bi)
10. [How to Deploy](#how-to-deploy)

## Project Description

<p align="justify">This project builds an <b>end-to-end Azure data engineering solution</b> for the sales of a car
dealership network. Sales arrive in an <b>Azure SQL Database</b> (the operational system). <b>Azure Data
Factory</b> copies only the new rows to the Data Lake using a <b>watermark</b>, and <b>Azure Databricks</b> with
<b>Unity Catalog</b> cleans the data and models it as a <b>star schema</b> (four type-1 slowly changing dimensions
and a sales fact) that <b>Power BI</b> reads.</p>

<p align="justify">The main ideas the project shows are: incremental loading instead of full reloads, idempotent
pipelines (running a load twice never duplicates revenue), surrogate keys with an unknown member, and
transformation logic that is unit-tested outside Databricks.</p>

## Technical Components

- **Azure SQL Database:** source system (`dbo.source_cars_data`) and watermark table.
- **Azure Data Factory:** source preparation and incremental ingestion; triggers the Databricks job.
- **Azure Data Lake Storage Gen2:** `bronze` (Parquet files), `silver` and `gold` (Delta tables).
- **Azure Databricks + Unity Catalog:** PySpark transformations, Delta Lake `MERGE`, a multi-task job.
- **Azure Key Vault and managed identities:** no keys or passwords in code.
- **Power BI:** reporting on the gold schema.
- **GitHub Actions + pytest:** tests for the transformations on every pull request.

## Data Architecture

```mermaid
flowchart LR
    GH[(GitHub CSV<br/>SalesData / IncrementalSales)] -->|PL_Source_Prep| SQL[(Azure SQL<br/>source_cars_data)]
    SQL -->|PL_Incremental_Ingestion<br/>Date_ID > watermark| BR[bronze/rawdata<br/>Parquet]
    BR --> SI[silver.sales<br/>Delta]
    SI --> D1[gold.dim_branch]
    SI --> D2[gold.dim_dealer]
    SI --> D3[gold.dim_model]
    SI --> D4[gold.dim_date]
    D1 & D2 & D3 & D4 --> F[gold.fact_sales]
    F --> PBI[Power BI]
```

<p align="justify">The project follows the <b>Medallion Architecture</b>: bronze keeps each incremental extract
as it came from the source, silver holds clean and enriched rows, and gold holds the star schema.</p>

## Repository Structure

```
ADF/                        Data Factory resources (Git integration layout)
  linkedService/ dataset/ pipeline/ trigger/
SQL/                        Source table, watermark table and stored procedure
Databricks/
  00_Setup_Unity_Catalog.py
  01_Silver_Transformation.py
  02_Gold_Dimension.py      one notebook, run once per dimension
  03_Gold_Fact_Sales.py
  lib/transformations.py    all transformation logic (pure PySpark)
  workflow/carsales_job.json
tests/                      pytest suite for lib/transformations.py
PowerBI/README.md           model and DAX measures
Data/                       SalesData.csv (initial load), IncrementalSales.csv (new sales)
```

Notebooks are stored in Databricks **source format** (`.py`): they import as notebooks in a Databricks Git
folder and read as plain Python on GitHub, so changes are easy to review.

## Source: Azure SQL Database

Scripts in [`SQL/`](SQL):

1. [`01_source_table.sql`](SQL/01_source_table.sql) creates `dbo.source_cars_data`.
2. [`02_watermark_table.sql`](SQL/02_watermark_table.sql) creates `dbo.water_table` with `last_load = 'DT00000'`.
3. [`03_sp_update_watermark.sql`](SQL/03_sp_update_watermark.sql) creates `dbo.UpdateWatermarkTable`.

`Date_ID` (`DT00001`, `DT00002`...) is a load sequence, so it is the watermark column. It is **not** a calendar
key: in this data the same `Date_ID` can belong to two different days, so the date dimension is built from
`Year`, `Month` and `Day` instead.

## Azure Data Factory (Incremental Ingestion)

### PL_Source_Prep

Copies a CSV from this repository (HTTP linked service to `raw.githubusercontent.com`) into
`dbo.source_cars_data`. Run it with `file_name = SalesData.csv` once, and later with
`file_name = IncrementalSales.csv` to simulate new sales arriving in the source.

### PL_Incremental_Ingestion

| Step | Activity | What it does |
| --- | --- | --- |
| 1 | Lookup `last_load` | Reads the watermark from `dbo.water_table`. |
| 1 | Lookup `current_load` | Reads `MAX(Date_ID)` from the source. |
| 2 | Copy `Copy_Increment` | Copies rows with `last_load < Date_ID <= current_load` to `bronze/rawdata/sales_<from>_to_<to>.parquet`. |
| 3 | Stored procedure `Update_Watermark` | Saves `current_load` as the new watermark, only after the copy succeeded. |
| 4 | Web `Run_Databricks_Job` | Starts the Databricks job through the Jobs API with the factory's managed identity. |

The two lookups run in parallel. If the copy fails, the watermark does not move, so the next run picks up the
same rows again. The trigger `tr_daily` runs the pipeline every day at 06:00 (Madrid time); it is saved as
stopped so nothing runs until you start it.

## Azure Databricks (Silver and Gold)

The job [`workflow/carsales_job.json`](Databricks/workflow/carsales_job.json) reads the notebooks straight from
this repository:

```mermaid
flowchart LR
    S[silver] --> B[dim_branch] & D[dim_dealer] & M[dim_model] & T[dim_date] --> F[fact_sales]
```

### Silver: `01_Silver_Transformation`

- Trims text, casts numbers, removes exact duplicates.
- Fills a missing `DealerName` with the name the same `Dealer_ID` has in another row. In this data the 31 rows
  without a name belong to 5 dealers that never have one, so they get `Unknown`.
- Builds `Sale_Date` from `Year`/`Month`/`Day`. The source contains 29-02-2019, which does not exist: that row
  keeps a null date instead of failing the run.
- Adds `Model_Category` (brand prefix of `Model_ID`, e.g. `BMW` from `BMW-M1`) and `Revenue_Per_Unit`.
- Stops before writing if a row would be lost or a business key is empty.

### Gold dimensions: `02_Gold_Dimension`

One parametrised notebook builds the four dimensions as **type-1 slowly changing dimensions**:

- a new business key gets the next surrogate key (`dim_<name>_key`);
- an existing key keeps its surrogate key and its attributes are updated with `MERGE`;
- every dimension has an **unknown member** with key `-1`.

### Gold fact: `03_Gold_Fact_Sales`

Joins silver to the dimensions and `MERGE`s on branch, dealer, model and `Date_ID` (the grain of a source row).
A row whose member is missing points to `-1` instead of being dropped, and the notebook checks that gold revenue
equals silver revenue.

### Results

Local end-to-end run of the notebooks with Delta Lake on the data in [`Data/`](Data):

| Run | fact_sales rows | Revenue | Branches | Dealers | Models | Dates |
| --- | --- | --- | --- | --- | --- | --- |
| Initial load (`SalesData.csv`) | 1,849 | 19,248,506,772 | 1,836 | 267 | 277 | 942 |
| Same load again | 1,849 | 19,248,506,772 | 1,836 | 267 | 277 | 942 |
| Incremental (`IncrementalSales.csv`) | 1,853 | 19,322,568,069 | 1,840 | 268 | 278 | 945 |

Dimension counts exclude the unknown member. Running the same load twice changes nothing, and the incremental
file adds 4 sales and the new members they bring (for example model `ZYXM13` gets the next surrogate key while
`BMW-M1` keeps its key).

## Testing and Data Quality

All transformation logic lives in [`Databricks/lib/transformations.py`](Databricks/lib/transformations.py) as
functions that take and return DataFrames. [`tests/`](tests) runs them on a local SparkSession against the real
CSV files: no row or revenue is lost, no dealer is left without a name, the invalid date is flagged, surrogate keys stay
stable across loads, and new members are numbered after the current maximum.

```bash
pip install -r requirements-dev.txt   # needs Java 17
pytest -q tests
```

GitHub Actions runs the same tests on every push and pull request
([`.github/workflows/tests.yml`](.github/workflows/tests.yml)).

## Power BI

Model, connection and DAX measures: [`PowerBI/README.md`](PowerBI/README.md).

## How to Deploy

1. Create a resource group with: Azure SQL Database, Storage account (hierarchical namespace) with containers
   `bronze`, `silver`, `gold`, Key Vault, Data Factory and a Databricks workspace with Unity Catalog.
2. Run the three scripts in `SQL/`. Store the SQL connection string in Key Vault as
   `sql-cars-connection-string`.
3. Give the Data Factory managed identity *Storage Blob Data Contributor* on the storage account and *Get* on
   Key Vault secrets.
4. Connect Data Factory to this repository (root folder `/ADF`) and replace the placeholders.
5. In Databricks, create the storage credential and external locations (see `00_Setup_Unity_Catalog`), run that
   notebook once, and create the job from `Databricks/workflow/carsales_job.json`. Put its id in the
   `Run_Databricks_Job` activity.
6. Run `PL_Source_Prep` with `SalesData.csv`, then `PL_Incremental_Ingestion`. To simulate new sales, run
   `PL_Source_Prep` with `IncrementalSales.csv` and `PL_Incremental_Ingestion` again.
