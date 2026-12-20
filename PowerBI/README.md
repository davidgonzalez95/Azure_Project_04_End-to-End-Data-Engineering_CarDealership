# Power BI

Power BI Desktop connects to the gold schema through a Databricks SQL Warehouse
(Databricks > Partner Connect > Power BI, or *Get data > Azure Databricks* with the warehouse's
server hostname and HTTP path). Import mode is enough at this size.

## Model

`fact_sales` in the middle, one-to-many from each dimension on its surrogate key:

| Dimension | Key | Attributes |
| --- | --- | --- |
| `dim_branch` | `dim_branch_key` | `Branch_ID`, `BranchName` |
| `dim_dealer` | `dim_dealer_key` | `Dealer_ID`, `DealerName` |
| `dim_model` | `dim_model_key` | `Model_ID`, `Model_Category`, `Product_Name` |
| `dim_date` | `dim_date_key` | `Sale_Date`, `Year`, `Quarter`, `Month`, `Month_Name`, `Day`, `Weekday` |

Mark `dim_date` as the date table (column `Sale_Date`). Key `-1` is the unknown member in every dimension.

## Measures

```DAX
Total Revenue = SUM ( fact_sales[Revenue] )

Units Sold = SUM ( fact_sales[Units_Sold] )

Avg Revenue per Unit = DIVIDE ( [Total Revenue], [Units Sold] )

Revenue PY =
CALCULATE ( [Total Revenue], SAMEPERIODLASTYEAR ( dim_date[Sale_Date] ) )

Revenue YoY % = DIVIDE ( [Total Revenue] - [Revenue PY], [Revenue PY] )

Top Brand Share =
DIVIDE (
    MAXX ( VALUES ( dim_model[Product_Name] ), [Total Revenue] ),
    CALCULATE ( [Total Revenue], ALL ( dim_model ) )
)
```

## Report pages

1. **Overview:** revenue, units and revenue per unit cards; revenue by year and month; YoY %.
2. **Brands and models:** revenue by `Product_Name` and `Model_Category`; top 10 models.
3. **Branches and dealers:** revenue by branch and dealer, with a slicer per year.
