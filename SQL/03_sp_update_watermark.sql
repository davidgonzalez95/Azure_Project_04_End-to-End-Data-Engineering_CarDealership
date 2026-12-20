-- Called by PL_Incremental_Ingestion after a successful copy.
CREATE OR ALTER PROCEDURE dbo.UpdateWatermarkTable
    @lastload VARCHAR(200)
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRANSACTION;
        UPDATE dbo.water_table SET last_load = @lastload;
    COMMIT TRANSACTION;
END;
