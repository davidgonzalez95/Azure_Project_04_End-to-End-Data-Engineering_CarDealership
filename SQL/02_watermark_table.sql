-- Watermark: the last Date_ID already copied to the bronze layer.
-- Date_ID is a load sequence (DT00001, DT00002...), so comparing it as text gives the right order.
CREATE TABLE dbo.water_table
(
    last_load VARCHAR(200)
);

-- Start before the first Date_ID so the first run copies everything.
INSERT INTO dbo.water_table VALUES ('DT00000');
