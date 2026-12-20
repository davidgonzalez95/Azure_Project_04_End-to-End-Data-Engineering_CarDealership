-- Source system: Azure SQL Database table that receives the dealership sales.
-- PL_Source_Prep loads Data/SalesData.csv here once; later files (Data/IncrementalSales.csv) simulate new sales.
CREATE TABLE dbo.source_cars_data
(
    Branch_ID     VARCHAR(200),
    Dealer_ID     VARCHAR(200),
    Model_ID      VARCHAR(200),
    Revenue       BIGINT,
    Units_Sold    BIGINT,
    Date_ID       VARCHAR(200),
    Day           INT,
    Month         INT,
    Year          INT,
    BranchName    VARCHAR(2000),
    DealerName    VARCHAR(2000),
    Product_Name  VARCHAR(200)
);
