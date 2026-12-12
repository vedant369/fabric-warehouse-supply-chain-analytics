/* ============================================================================
   02_warehouse_build.sql
   Warehouse & Supply-Chain Analytics - Fabric Warehouse build script

   HOW TO RUN
     1. Run notebook 01_ingest_generate_and_stage first (it creates the staging
        tables in lakehouse lh_supplychain). Wait ~1 minute after it finishes.
     2. Open warehouse wh_supplychain -> New SQL query -> paste this whole file -> Run.
        (The Fabric SQL editor runs each GO-separated batch in order.)
     3. Re-running the script rebuilds everything from staging (safe, but it
        resets exception review statuses).

   LAYERS
     ctl    : watermarks, pipeline run log, data-quality results, schema-drift log
     ref    : reference data (ABC count tolerances)
     silver : cleaned, de-duplicated, incrementally merged source data
     gold   : star schema for Power BI + reconciliation + exception queue
     etl    : stored procedures

   ASSUMES lakehouse lh_supplychain and warehouse wh_supplychain are in the SAME
   workspace (cross-database queries use lh_supplychain.dbo.<table>).
   ============================================================================ */

-- ---------------------------------------------------------------------------
-- 0. Schemas
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ctl')    EXEC('CREATE SCHEMA ctl');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ref')    EXEC('CREATE SCHEMA ref');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'silver') EXEC('CREATE SCHEMA silver');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'gold')   EXEC('CREATE SCHEMA gold');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'etl')    EXEC('CREATE SCHEMA etl');
GO

-- ---------------------------------------------------------------------------
-- 1. Control + reference tables
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS ctl.watermark;
CREATE TABLE ctl.watermark (
    source_name       VARCHAR(100) NOT NULL,
    last_ingested_ts  DATETIME2(6) NOT NULL,
    updated_ts        DATETIME2(6) NULL
);

DROP TABLE IF EXISTS ctl.pipeline_run_log;
CREATE TABLE ctl.pipeline_run_log (
    run_id        VARCHAR(100) NOT NULL,
    step_name     VARCHAR(100) NOT NULL,
    status        VARCHAR(20)  NOT NULL,
    message       VARCHAR(4000) NULL,
    run_start_ts  DATETIME2(6) NULL,
    run_end_ts    DATETIME2(6) NULL
);

DROP TABLE IF EXISTS ctl.dq_results;
CREATE TABLE ctl.dq_results (
    run_id       VARCHAR(100) NOT NULL,
    run_ts       DATETIME2(6) NOT NULL,
    check_name   VARCHAR(200) NOT NULL,
    table_name   VARCHAR(200) NOT NULL,
    failed_rows  INT          NOT NULL,
    severity     VARCHAR(10)  NOT NULL,   -- FAIL = blocks trust, WARN = handled/monitored
    status       VARCHAR(10)  NOT NULL    -- PASS / WARN / FAIL
);

DROP TABLE IF EXISTS ctl.schema_drift_log;
CREATE TABLE ctl.schema_drift_log (
    batch_id     VARCHAR(50)   NULL,
    source_name  VARCHAR(100)  NULL,
    file_path    VARCHAR(1000) NULL,
    column_name  VARCHAR(200)  NULL,
    change_type  VARCHAR(50)   NULL,
    detail       VARCHAR(1000) NULL,
    detected_ts  DATETIME2(6)  NULL
);

DROP TABLE IF EXISTS ref.abc_tolerance;
CREATE TABLE ref.abc_tolerance (
    abc_class      VARCHAR(1) NOT NULL,
    tolerance_pct  FLOAT      NOT NULL,   -- allowed |variance| as % of expected qty
    abc_weight     INT        NOT NULL    -- used in exception priority scoring
);
INSERT INTO ref.abc_tolerance VALUES ('A', 0.00, 3), ('B', 0.02, 2), ('C', 0.05, 1);

INSERT INTO ctl.watermark (source_name, last_ingested_ts, updated_ts)
SELECT s, '1900-01-01', NULL
FROM (VALUES ('stg_erp_site_master'), ('stg_erp_item_master'), ('stg_erp_onhand'),
             ('stg_erp_sales_order_lines'), ('stg_wms_receipts'), ('stg_wms_picks'),
             ('stg_wms_cycle_counts'), ('stg_wms_onhand'), ('stg_edi_asn_856')) v(s);
GO

-- ---------------------------------------------------------------------------
-- 2. Silver tables
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS silver.site;
CREATE TABLE silver.site (
    site_id VARCHAR(20), site_name VARCHAR(200), region VARCHAR(100), site_type VARCHAR(50),
    _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.item;
CREATE TABLE silver.item (
    item_id VARCHAR(50), item_name VARCHAR(200), category VARCHAR(100), abc_class VARCHAR(1),
    unit_cost DECIMAL(18,4), case_pack INT, base_uom VARCHAR(10), created_date DATE,
    is_inferred INT,                         -- 1 = placeholder created because a fact arrived before the master record
    _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.receipt;
CREATE TABLE silver.receipt (
    receipt_id VARCHAR(50), asn_id VARCHAR(50), po_number VARCHAR(50), site_id VARCHAR(20),
    item_id VARCHAR(50), location_id VARCHAR(50), qty DECIMAL(18,2), uom VARCHAR(10), lot_number VARCHAR(50),
    dock_arrival_ts DATETIME2(6), putaway_ts DATETIME2(6), _source_file VARCHAR(500), _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.asn;
CREATE TABLE silver.asn (
    asn_id VARCHAR(50), po_number VARCHAR(50), supplier_id VARCHAR(50), site_id VARCHAR(20),
    item_id VARCHAR(50), expected_qty DECIMAL(18,2), ship_date DATE, edi_received_ts DATETIME2(6),
    carrier_scac VARCHAR(10), _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.sales_order_line;
CREATE TABLE silver.sales_order_line (
    order_id VARCHAR(50), line_no INT, site_id VARCHAR(20), customer_id VARCHAR(50), item_id VARCHAR(50),
    ordered_qty DECIMAL(18,2), order_ts DATETIME2(6), requested_ship_date DATE, _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.pick;
CREATE TABLE silver.pick (
    pick_id VARCHAR(50), order_id VARCHAR(50), line_no INT, site_id VARCHAR(20), item_id VARCHAR(50),
    location_id VARCHAR(50), picker_id VARCHAR(50), picked_qty DECIMAL(18,2),
    pick_start_ts DATETIME2(6), pick_end_ts DATETIME2(6), _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.cycle_count;
CREATE TABLE silver.cycle_count (
    count_id VARCHAR(50), site_id VARCHAR(20), item_id VARCHAR(50), location_id VARCHAR(50),
    counter_id VARCHAR(50), counted_qty DECIMAL(18,2), count_ts DATETIME2(6), _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.wms_onhand;
CREATE TABLE silver.wms_onhand (
    snapshot_date DATE, site_id VARCHAR(20), item_id VARCHAR(50), location_id VARCHAR(50),
    onhand_qty DECIMAL(18,2), _ingested_ts DATETIME2(6));

DROP TABLE IF EXISTS silver.erp_onhand;
CREATE TABLE silver.erp_onhand (
    snapshot_date DATE, site_id VARCHAR(20), item_id VARCHAR(50), physical_qty DECIMAL(18,2),
    _ingested_ts DATETIME2(6));
GO

-- ---------------------------------------------------------------------------
-- 3. Gold tables (star schema). Only INT / FLOAT / VARCHAR / DATE / DATETIME2
--    so the Direct Lake semantic model maps every column cleanly.
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS gold.dim_date;
CREATE TABLE gold.dim_date (
    date_key INT, [date] DATE, [year] INT, month_num INT, month_name VARCHAR(20), year_month VARCHAR(7),
    week_start DATE, day_name VARCHAR(20), is_weekend INT);

DROP TABLE IF EXISTS gold.dim_site;
CREATE TABLE gold.dim_site (site_id VARCHAR(20), site_name VARCHAR(200), region VARCHAR(100), site_type VARCHAR(50));

DROP TABLE IF EXISTS gold.dim_item;
CREATE TABLE gold.dim_item (
    item_id VARCHAR(50), item_name VARCHAR(200), category VARCHAR(100), abc_class VARCHAR(1),
    unit_cost FLOAT, case_pack INT, is_inferred INT, master_status VARCHAR(30));

DROP TABLE IF EXISTS gold.dim_picker;
CREATE TABLE gold.dim_picker (picker_id VARCHAR(50), site_id VARCHAR(20));

DROP TABLE IF EXISTS gold.sec_user_site;
CREATE TABLE gold.sec_user_site (user_email VARCHAR(200), site_id VARCHAR(20));

DROP TABLE IF EXISTS gold.fact_receipt;
CREATE TABLE gold.fact_receipt (
    receipt_id VARCHAR(50), asn_id VARCHAR(50), site_id VARCHAR(20), item_id VARCHAR(50), date_key INT,
    dock_arrival_ts DATETIME2(6), putaway_ts DATETIME2(6), qty INT,
    dock_to_stock_minutes INT,       -- NULL when not yet put away or timestamps invalid
    is_putaway_complete INT, is_bad_timestamp INT,
    has_asn INT, is_asn_late INT, asn_qty_variance INT, lot_number VARCHAR(50));

DROP TABLE IF EXISTS gold.fact_pick;
CREATE TABLE gold.fact_pick (
    pick_id VARCHAR(50), order_id VARCHAR(50), line_no INT, site_id VARCHAR(20), item_id VARCHAR(50),
    picker_id VARCHAR(50), date_key INT, pick_start_ts DATETIME2(6), pick_end_ts DATETIME2(6),
    picked_qty INT, pick_seconds INT, shift VARCHAR(10));

DROP TABLE IF EXISTS gold.fact_order_line;
CREATE TABLE gold.fact_order_line (
    order_id VARCHAR(50), line_no INT, site_id VARCHAR(20), item_id VARCHAR(50), customer_id VARCHAR(50),
    date_key INT, ordered_qty INT, shipped_qty INT, is_line_filled INT, is_order_complete INT);

DROP TABLE IF EXISTS gold.fact_onhand_snapshot;
CREATE TABLE gold.fact_onhand_snapshot (
    snapshot_date DATE, date_key INT, site_id VARCHAR(20), item_id VARCHAR(50),
    wms_qty INT, erp_qty INT, erp_wms_diff INT, onhand_value FLOAT);

DROP TABLE IF EXISTS gold.fact_inventory_recon;
CREATE TABLE gold.fact_inventory_recon (
    count_id VARCHAR(50), site_id VARCHAR(20), item_id VARCHAR(50), location_id VARCHAR(50),
    site_item_key VARCHAR(80), date_key INT, count_ts DATETIME2(6),
    abc_class VARCHAR(1), case_pack INT, unit_cost FLOAT, tolerance_pct FLOAT,
    wms_qty_sod INT,                 -- WMS system qty at start of count day (prior EOD snapshot)
    putaway_before_count INT,        -- stock put away between snapshot and count time
    picked_before_count INT,         -- stock picked between snapshot and count time
    expected_system_qty INT,         -- wms_qty_sod + putaway_before_count - picked_before_count
    erp_qty_sod INT, counted_qty INT,
    naive_variance_qty INT,          -- counted - snapshot (no timing adjustment)
    variance_qty INT,                -- counted - expected_system_qty
    variance_value FLOAT, abs_variance_pct FLOAT,
    naive_status VARCHAR(30), recon_status VARCHAR(30),
    is_timing_resolved INT,          -- 1 = looked wrong on the naive compare, correct after timing adjustment
    is_erp_wms_mismatch INT, is_accurate INT);

DROP TABLE IF EXISTS gold.exception_sku_queue;
CREATE TABLE gold.exception_sku_queue (
    site_id VARCHAR(20), item_id VARCHAR(50), site_item_key VARCHAR(80), abc_class VARCHAR(1),
    latest_count_id VARCHAR(50), latest_count_date DATE, latest_status VARCHAR(30),
    counts_90d INT, exceptions_90d INT, exceptions_last3 INT,
    abs_variance_value_90d FLOAT, latest_variance_qty FLOAT, latest_variance_value FLOAT,
    variance_zscore FLOAT, is_chronic INT, priority_score FLOAT, priority_band VARCHAR(10),
    primary_reason VARCHAR(100),
    status VARCHAR(20),              -- Open / Under Review / Resolved / Auto-closed
    assigned_to VARCHAR(200), review_notes VARCHAR(1000),
    first_flagged_ts DATETIME2(6), last_updated_ts DATETIME2(6), resolved_ts DATETIME2(6));

/* Row-level security mapping. Replace the emails with real users (or test
   accounts) before testing the SiteManager role in Power BI. Corporate users
   need no rows - they get the Corporate role (no filter). */
INSERT INTO gold.sec_user_site VALUES
    ('site.manager.s01@yourdomain.com', 'S01'),
    ('site.manager.s02@yourdomain.com', 'S02'),
    ('site.manager.s03@yourdomain.com', 'S03'),
    ('regional.manager@yourdomain.com', 'S01'),
    ('regional.manager@yourdomain.com', 'S02');
GO

/* ===========================================================================
   4. Silver load procedures - incremental by watermark on _ingested_ts.
      Pattern: read only staging rows newer than the watermark, de-duplicate
      with ROW_NUMBER, MERGE (upsert) into silver, then move the watermark.
      Re-running is safe: MERGE never creates duplicates.
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_load_silver_site;
GO
CREATE PROCEDURE etl.usp_load_silver_site AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_erp_site_master');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_erp_site_master);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT site_id, site_name, region, site_type, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY site_id ORDER BY _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_erp_site_master
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.site AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.site_id = s.site_id
    WHEN MATCHED THEN UPDATE SET
        t.site_name = s.site_name, t.region = s.region, t.site_type = s.site_type, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (site_id, site_name, region, site_type, _ingested_ts)
        VALUES (s.site_id, s.site_name, s.region, s.site_type, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_erp_site_master';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_item;
GO
CREATE PROCEDURE etl.usp_load_silver_item AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_erp_item_master');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_erp_item_master);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT item_id, item_name, category, abc_class, unit_cost, CAST(case_pack AS INT) AS case_pack,
               base_uom, created_date, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY item_id ORDER BY _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_erp_item_master
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.item AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.item_id = s.item_id
    WHEN MATCHED THEN UPDATE SET            -- also replaces any inferred placeholder with the real master record
        t.item_name = s.item_name, t.category = s.category, t.abc_class = s.abc_class,
        t.unit_cost = s.unit_cost, t.case_pack = s.case_pack, t.base_uom = s.base_uom,
        t.created_date = s.created_date, t.is_inferred = 0, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (item_id, item_name, category, abc_class, unit_cost, case_pack, base_uom,
                                  created_date, is_inferred, _ingested_ts)
        VALUES (s.item_id, s.item_name, s.category, s.abc_class, s.unit_cost, s.case_pack, s.base_uom,
                s.created_date, 0, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_erp_item_master';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_receipt;
GO
CREATE PROCEDURE etl.usp_load_silver_receipt AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_wms_receipts');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_receipts);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    /* A receipt can arrive twice: first on the dock-arrival day without putaway_ts,
       then again on the putaway day with putaway_ts filled (late-arriving update),
       and occasionally as a full file re-send (duplicate). Keep the most complete,
       most recent version. */
    WITH src AS (
        SELECT receipt_id, asn_id, po_number, site_id, item_id, location_id, qty, uom, lot_number,
               dock_arrival_ts, putaway_ts, _source_file, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY receipt_id
                                  ORDER BY CASE WHEN putaway_ts IS NULL THEN 1 ELSE 0 END,
                                           _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_wms_receipts
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.receipt AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.receipt_id = s.receipt_id
    WHEN MATCHED AND (t.putaway_ts IS NULL OR s.putaway_ts IS NOT NULL) THEN UPDATE SET
        t.asn_id = s.asn_id, t.po_number = s.po_number, t.site_id = s.site_id, t.item_id = s.item_id,
        t.location_id = s.location_id, t.qty = s.qty,
        t.uom = COALESCE(s.uom, t.uom), t.lot_number = COALESCE(s.lot_number, t.lot_number),
        t.dock_arrival_ts = s.dock_arrival_ts, t.putaway_ts = COALESCE(s.putaway_ts, t.putaway_ts),
        t._source_file = s._source_file, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (receipt_id, asn_id, po_number, site_id, item_id, location_id, qty, uom, lot_number,
                                  dock_arrival_ts, putaway_ts, _source_file, _ingested_ts)
        VALUES (s.receipt_id, s.asn_id, s.po_number, s.site_id, s.item_id, s.location_id, s.qty, s.uom, s.lot_number,
                s.dock_arrival_ts, s.putaway_ts, s._source_file, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_wms_receipts';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_asn;
GO
CREATE PROCEDURE etl.usp_load_silver_asn AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_edi_asn_856');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_edi_asn_856);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT asn_id, po_number, supplier_id, ship_to_site AS site_id, item_id, expected_qty, ship_date,
               edi_received_ts, carrier_scac, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY asn_id ORDER BY edi_received_ts DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_edi_asn_856
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.asn AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.asn_id = s.asn_id
    WHEN MATCHED THEN UPDATE SET
        t.po_number = s.po_number, t.supplier_id = s.supplier_id, t.site_id = s.site_id, t.item_id = s.item_id,
        t.expected_qty = s.expected_qty, t.ship_date = s.ship_date, t.edi_received_ts = s.edi_received_ts,
        t.carrier_scac = COALESCE(s.carrier_scac, t.carrier_scac), t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (asn_id, po_number, supplier_id, site_id, item_id, expected_qty, ship_date,
                                  edi_received_ts, carrier_scac, _ingested_ts)
        VALUES (s.asn_id, s.po_number, s.supplier_id, s.site_id, s.item_id, s.expected_qty, s.ship_date,
                s.edi_received_ts, s.carrier_scac, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_edi_asn_856';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_sales_order_line;
GO
CREATE PROCEDURE etl.usp_load_silver_sales_order_line AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_erp_sales_order_lines');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_erp_sales_order_lines);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT order_id, CAST(line_no AS INT) AS line_no, site_id, customer_id, item_id, ordered_qty, order_ts,
               requested_ship_date, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY order_id, line_no ORDER BY _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_erp_sales_order_lines
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.sales_order_line AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.order_id = s.order_id AND t.line_no = s.line_no
    WHEN MATCHED THEN UPDATE SET
        t.site_id = s.site_id, t.customer_id = s.customer_id, t.item_id = s.item_id, t.ordered_qty = s.ordered_qty,
        t.order_ts = s.order_ts, t.requested_ship_date = s.requested_ship_date, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (order_id, line_no, site_id, customer_id, item_id, ordered_qty, order_ts,
                                  requested_ship_date, _ingested_ts)
        VALUES (s.order_id, s.line_no, s.site_id, s.customer_id, s.item_id, s.ordered_qty, s.order_ts,
                s.requested_ship_date, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_erp_sales_order_lines';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_pick;
GO
CREATE PROCEDURE etl.usp_load_silver_pick AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_wms_picks');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_picks);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT pick_id, order_id, CAST(line_no AS INT) AS line_no, site_id, item_id, location_id, picker_id,
               picked_qty, pick_start_ts, pick_end_ts, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY pick_id ORDER BY _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_wms_picks
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.pick AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.pick_id = s.pick_id
    WHEN MATCHED THEN UPDATE SET
        t.order_id = s.order_id, t.line_no = s.line_no, t.site_id = s.site_id, t.item_id = s.item_id,
        t.location_id = s.location_id, t.picker_id = s.picker_id, t.picked_qty = s.picked_qty,
        t.pick_start_ts = s.pick_start_ts, t.pick_end_ts = s.pick_end_ts, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (pick_id, order_id, line_no, site_id, item_id, location_id, picker_id, picked_qty,
                                  pick_start_ts, pick_end_ts, _ingested_ts)
        VALUES (s.pick_id, s.order_id, s.line_no, s.site_id, s.item_id, s.location_id, s.picker_id, s.picked_qty,
                s.pick_start_ts, s.pick_end_ts, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_wms_picks';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_cycle_count;
GO
CREATE PROCEDURE etl.usp_load_silver_cycle_count AS
BEGIN
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_wms_cycle_counts');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_cycle_counts);
    IF @new_wm IS NULL OR @new_wm <= @wm RETURN;

    WITH src AS (
        SELECT count_id, site_id, item_id, location_id, counter_id, counted_qty, count_ts, _ingested_ts,
               ROW_NUMBER() OVER (PARTITION BY count_id ORDER BY _file_date DESC, _ingested_ts DESC) AS rn
        FROM lh_supplychain.dbo.stg_wms_cycle_counts
        WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
    )
    MERGE silver.cycle_count AS t
    USING (SELECT * FROM src WHERE rn = 1) AS s
        ON t.count_id = s.count_id
    WHEN MATCHED THEN UPDATE SET
        t.site_id = s.site_id, t.item_id = s.item_id, t.location_id = s.location_id, t.counter_id = s.counter_id,
        t.counted_qty = s.counted_qty, t.count_ts = s.count_ts, t._ingested_ts = s._ingested_ts
    WHEN NOT MATCHED THEN INSERT (count_id, site_id, item_id, location_id, counter_id, counted_qty, count_ts, _ingested_ts)
        VALUES (s.count_id, s.site_id, s.item_id, s.location_id, s.counter_id, s.counted_qty, s.count_ts, s._ingested_ts);

    UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
    WHERE source_name = 'stg_wms_cycle_counts';
END
GO

DROP PROCEDURE IF EXISTS etl.usp_load_silver_onhand;
GO
CREATE PROCEDURE etl.usp_load_silver_onhand AS
BEGIN
    -- WMS on-hand snapshot (by location)
    DECLARE @wm DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_wms_onhand');
    DECLARE @new_wm DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_onhand);
    IF @new_wm IS NOT NULL AND @new_wm > @wm
    BEGIN
        ;WITH src AS (
            SELECT snapshot_date, site_id, item_id, location_id, onhand_qty, _ingested_ts,
                   ROW_NUMBER() OVER (PARTITION BY snapshot_date, site_id, item_id, location_id
                                      ORDER BY _ingested_ts DESC) AS rn
            FROM lh_supplychain.dbo.stg_wms_onhand
            WHERE _ingested_ts > @wm AND _ingested_ts <= @new_wm
        )
        MERGE silver.wms_onhand AS t
        USING (SELECT * FROM src WHERE rn = 1) AS s
            ON t.snapshot_date = s.snapshot_date AND t.site_id = s.site_id
           AND t.item_id = s.item_id AND t.location_id = s.location_id
        WHEN MATCHED THEN UPDATE SET t.onhand_qty = s.onhand_qty, t._ingested_ts = s._ingested_ts
        WHEN NOT MATCHED THEN INSERT (snapshot_date, site_id, item_id, location_id, onhand_qty, _ingested_ts)
            VALUES (s.snapshot_date, s.site_id, s.item_id, s.location_id, s.onhand_qty, s._ingested_ts);

        UPDATE ctl.watermark SET last_ingested_ts = @new_wm, updated_ts = SYSUTCDATETIME()
        WHERE source_name = 'stg_wms_onhand';
    END;

    -- ERP on-hand snapshot (by site)
    DECLARE @wm2 DATETIME2(6) = (SELECT last_ingested_ts FROM ctl.watermark WHERE source_name = 'stg_erp_onhand');
    DECLARE @new_wm2 DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_erp_onhand);
    IF @new_wm2 IS NOT NULL AND @new_wm2 > @wm2
    BEGIN
        ;WITH src AS (
            SELECT snapshot_date, site_id, item_id, physical_qty, _ingested_ts,
                   ROW_NUMBER() OVER (PARTITION BY snapshot_date, site_id, item_id ORDER BY _ingested_ts DESC) AS rn
            FROM lh_supplychain.dbo.stg_erp_onhand
            WHERE _ingested_ts > @wm2 AND _ingested_ts <= @new_wm2
        )
        MERGE silver.erp_onhand AS t
        USING (SELECT * FROM src WHERE rn = 1) AS s
            ON t.snapshot_date = s.snapshot_date AND t.site_id = s.site_id AND t.item_id = s.item_id
        WHEN MATCHED THEN UPDATE SET t.physical_qty = s.physical_qty, t._ingested_ts = s._ingested_ts
        WHEN NOT MATCHED THEN INSERT (snapshot_date, site_id, item_id, physical_qty, _ingested_ts)
            VALUES (s.snapshot_date, s.site_id, s.item_id, s.physical_qty, s._ingested_ts);

        UPDATE ctl.watermark SET last_ingested_ts = @new_wm2, updated_ts = SYSUTCDATETIME()
        WHERE source_name = 'stg_erp_onhand';
    END;
END
GO

/* Late-arriving dimension members: any SKU referenced by a fact but not yet in
   the ERP item master gets an inferred placeholder, so no fact rows are dropped.
   When the master record arrives, usp_load_silver_item overwrites it (is_inferred -> 0). */
DROP PROCEDURE IF EXISTS etl.usp_add_inferred_items;
GO
CREATE PROCEDURE etl.usp_add_inferred_items AS
BEGIN
    INSERT INTO silver.item (item_id, item_name, category, abc_class, unit_cost, case_pack, base_uom,
                             created_date, is_inferred, _ingested_ts)
    SELECT x.item_id, 'Unknown - pending item master', 'Unknown', 'C', 0, 1, 'EA', NULL, 1, SYSUTCDATETIME()
    FROM (
        SELECT item_id FROM silver.receipt
        UNION SELECT item_id FROM silver.pick
        UNION SELECT item_id FROM silver.cycle_count
        UNION SELECT item_id FROM silver.sales_order_line
        UNION SELECT item_id FROM silver.wms_onhand
        UNION SELECT item_id FROM silver.asn
    ) AS x
    WHERE x.item_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM silver.item AS i WHERE i.item_id = x.item_id);
END
GO

/* ===========================================================================
   5. Gold build - dimensions and facts rebuilt from silver each run.
      (At this data volume a full rebuild is fast and always consistent with
       late-arriving updates; at enterprise scale switch to a rolling
       reprocess window on the affected dates.)
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_build_gold;
GO
CREATE PROCEDURE etl.usp_build_gold AS
BEGIN
    -- dim_date -------------------------------------------------------------
    DECLARE @start DATE = (
        SELECT DATEADD(DAY, -7, MIN(d)) FROM (
            SELECT MIN(CAST(order_ts AS DATE)) AS d FROM silver.sales_order_line
            UNION ALL SELECT MIN(snapshot_date) FROM silver.wms_onhand
            UNION ALL SELECT MIN(CAST(dock_arrival_ts AS DATE)) FROM silver.receipt
        ) AS m);
    IF @start IS NULL SET @start = DATEADD(DAY, -120, CAST(SYSUTCDATETIME() AS DATE));
    DECLARE @end DATE = DATEADD(DAY, 30, CAST(SYSUTCDATETIME() AS DATE));

    TRUNCATE TABLE gold.dim_date;
    WITH n AS (
        SELECT a.v + b.v * 10 + c.v * 100 + d.v * 1000 AS i
        FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS a(v)
        CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS b(v)
        CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS c(v)
        CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d(v)
    ), dt AS (
        SELECT DATEADD(DAY, i, @start) AS d FROM n WHERE DATEADD(DAY, i, @start) <= @end
    )
    INSERT INTO gold.dim_date (date_key, [date], [year], month_num, month_name, year_month, week_start, day_name, is_weekend)
    SELECT YEAR(d) * 10000 + MONTH(d) * 100 + DAY(d), d, YEAR(d), MONTH(d), DATENAME(MONTH, d),
           CONVERT(VARCHAR(7), d, 120),
           DATEADD(DAY, -(DATEDIFF(DAY, CAST('1900-01-01' AS DATE), d) % 7), d),   -- Monday week start (1900-01-01 was a Monday)
           DATENAME(WEEKDAY, d),
           CASE WHEN DATENAME(WEEKDAY, d) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END
    FROM dt;

    -- dimensions -------------------------------------------------------------
    TRUNCATE TABLE gold.dim_site;
    INSERT INTO gold.dim_site (site_id, site_name, region, site_type)
    SELECT site_id, site_name, region, site_type FROM silver.site;

    TRUNCATE TABLE gold.dim_item;
    INSERT INTO gold.dim_item (item_id, item_name, category, abc_class, unit_cost, case_pack, is_inferred, master_status)
    SELECT item_id, item_name, category, abc_class, CAST(unit_cost AS FLOAT), case_pack, is_inferred,
           CASE WHEN is_inferred = 1 THEN 'Inferred (pending master)' ELSE 'Mastered' END
    FROM silver.item;

    TRUNCATE TABLE gold.dim_picker;
    INSERT INTO gold.dim_picker (picker_id, site_id)
    SELECT picker_id, MIN(site_id) FROM silver.pick WHERE picker_id IS NOT NULL GROUP BY picker_id;

    -- fact_receipt (dock-to-stock, ASN timeliness) ---------------------------
    TRUNCATE TABLE gold.fact_receipt;
    INSERT INTO gold.fact_receipt
    SELECT r.receipt_id, r.asn_id, r.site_id, r.item_id,
           YEAR(r.dock_arrival_ts) * 10000 + MONTH(r.dock_arrival_ts) * 100 + DAY(r.dock_arrival_ts),
           r.dock_arrival_ts, r.putaway_ts, CAST(r.qty AS INT),
           CASE WHEN r.putaway_ts IS NULL OR r.putaway_ts < r.dock_arrival_ts THEN NULL
                ELSE DATEDIFF(MINUTE, r.dock_arrival_ts, r.putaway_ts) END,
           CASE WHEN r.putaway_ts IS NOT NULL THEN 1 ELSE 0 END,
           CASE WHEN r.putaway_ts < r.dock_arrival_ts THEN 1 ELSE 0 END,
           CASE WHEN a.asn_id IS NOT NULL THEN 1 ELSE 0 END,
           CASE WHEN a.edi_received_ts > r.dock_arrival_ts THEN 1 ELSE 0 END,
           CAST(r.qty - a.expected_qty AS INT),
           r.lot_number
    FROM silver.receipt AS r
    LEFT JOIN silver.asn AS a ON a.asn_id = r.asn_id;

    -- fact_pick (pick rate) --------------------------------------------------
    TRUNCATE TABLE gold.fact_pick;
    INSERT INTO gold.fact_pick
    SELECT p.pick_id, p.order_id, p.line_no, p.site_id, p.item_id, p.picker_id,
           YEAR(p.pick_start_ts) * 10000 + MONTH(p.pick_start_ts) * 100 + DAY(p.pick_start_ts),
           p.pick_start_ts, p.pick_end_ts, CAST(p.picked_qty AS INT),
           DATEDIFF(SECOND, p.pick_start_ts, p.pick_end_ts),
           CASE WHEN DATEPART(HOUR, p.pick_start_ts) * 60 + DATEPART(MINUTE, p.pick_start_ts) < 870 THEN 'Day' ELSE 'Evening' END
    FROM silver.pick AS p;

    -- fact_order_line (order fill / line fill) -------------------------------
    TRUNCATE TABLE gold.fact_order_line;
    WITH shipped AS (
        SELECT order_id, line_no, SUM(picked_qty) AS shipped_qty
        FROM silver.pick GROUP BY order_id, line_no
    ), lines AS (
        SELECT o.order_id, o.line_no, o.site_id, o.item_id, o.customer_id,
               YEAR(o.order_ts) * 10000 + MONTH(o.order_ts) * 100 + DAY(o.order_ts) AS date_key,
               CAST(o.ordered_qty AS INT) AS ordered_qty,
               CAST(ISNULL(s.shipped_qty, 0) AS INT) AS shipped_qty,
               CASE WHEN ISNULL(s.shipped_qty, 0) >= o.ordered_qty THEN 1 ELSE 0 END AS is_line_filled
        FROM silver.sales_order_line AS o
        LEFT JOIN shipped AS s ON s.order_id = o.order_id AND s.line_no = o.line_no
    )
    INSERT INTO gold.fact_order_line
    SELECT order_id, line_no, site_id, item_id, customer_id, date_key, ordered_qty, shipped_qty, is_line_filled,
           MIN(is_line_filled) OVER (PARTITION BY order_id)
    FROM lines;

    -- fact_onhand_snapshot (inventory value, ERP vs WMS sync) ----------------
    TRUNCATE TABLE gold.fact_onhand_snapshot;
    WITH w AS (
        SELECT snapshot_date, site_id, item_id, SUM(onhand_qty) AS wms_qty
        FROM silver.wms_onhand GROUP BY snapshot_date, site_id, item_id
    )
    INSERT INTO gold.fact_onhand_snapshot
    SELECT w.snapshot_date,
           YEAR(w.snapshot_date) * 10000 + MONTH(w.snapshot_date) * 100 + DAY(w.snapshot_date),
           w.site_id, w.item_id, CAST(w.wms_qty AS INT), CAST(e.physical_qty AS INT),
           CAST(ISNULL(e.physical_qty, 0) - w.wms_qty AS INT),
           CAST(w.wms_qty * ISNULL(i.unit_cost, 0) AS FLOAT)
    FROM w
    LEFT JOIN silver.erp_onhand AS e
           ON e.snapshot_date = w.snapshot_date AND e.site_id = w.site_id AND e.item_id = w.item_id
    LEFT JOIN silver.item AS i ON i.item_id = w.item_id;
END
GO

/* ===========================================================================
   6. Inventory reconciliation: system inventory vs cycle counts
      expected_system_qty = WMS qty at start of count day
                          + stock put away before the count
                          - stock picked before the count
      Comparing against the raw snapshot (naive) flags in-flight activity as
      false variances; the timing-adjusted compare removes them.
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_reconcile_inventory;
GO
CREATE PROCEDURE etl.usp_reconcile_inventory AS
BEGIN
    TRUNCATE TABLE gold.fact_inventory_recon;

    WITH c AS (
        SELECT cc.count_id, cc.site_id, cc.item_id, cc.location_id, cc.count_ts, cc.counted_qty,
               CAST(cc.count_ts AS DATE) AS count_date,
               CAST(CAST(cc.count_ts AS DATE) AS DATETIME2(6)) AS count_day_start
        FROM silver.cycle_count AS cc
    ), sod AS (
        SELECT DATEADD(DAY, 1, snapshot_date) AS applies_to_date, site_id, item_id, SUM(onhand_qty) AS qty
        FROM silver.wms_onhand GROUP BY snapshot_date, site_id, item_id
    ), erp AS (
        SELECT DATEADD(DAY, 1, snapshot_date) AS applies_to_date, site_id, item_id, physical_qty AS qty
        FROM silver.erp_onhand
    ), put AS (
        SELECT c.count_id, SUM(r.qty) AS qty
        FROM c JOIN silver.receipt AS r
          ON r.site_id = c.site_id AND r.item_id = c.item_id
         AND r.putaway_ts >= c.count_day_start AND r.putaway_ts < c.count_ts
         AND r.putaway_ts >= r.dock_arrival_ts
        GROUP BY c.count_id
    ), pk AS (
        SELECT c.count_id, SUM(p.picked_qty) AS qty
        FROM c JOIN silver.pick AS p
          ON p.site_id = c.site_id AND p.item_id = c.item_id
         AND p.pick_end_ts >= c.count_day_start AND p.pick_end_ts < c.count_ts
        GROUP BY c.count_id
    ), base AS (
        SELECT c.count_id, c.site_id, c.item_id, c.location_id, c.count_ts, c.count_date,
               ISNULL(i.abc_class, 'C') AS abc_class, ISNULL(i.case_pack, 1) AS case_pack,
               CAST(ISNULL(i.unit_cost, 0) AS FLOAT) AS unit_cost,
               t.tolerance_pct,
               s.qty AS wms_qty_sod,
               ISNULL(put.qty, 0) AS put_qty,
               ISNULL(pk.qty, 0) AS pick_qty,
               ISNULL(s.qty, 0) + ISNULL(put.qty, 0) - ISNULL(pk.qty, 0) AS expected_qty,
               e.qty AS erp_qty_sod,
               c.counted_qty
        FROM c
        LEFT JOIN sod AS s ON s.applies_to_date = c.count_date AND s.site_id = c.site_id AND s.item_id = c.item_id
        LEFT JOIN erp AS e ON e.applies_to_date = c.count_date AND e.site_id = c.site_id AND e.item_id = c.item_id
        LEFT JOIN put ON put.count_id = c.count_id
        LEFT JOIN pk  ON pk.count_id  = c.count_id
        LEFT JOIN silver.item AS i ON i.item_id = c.item_id
        LEFT JOIN ref.abc_tolerance AS t ON t.abc_class = ISNULL(i.abc_class, 'C')
    ), scored AS (
        SELECT b.*,
               b.counted_qty - b.expected_qty AS var_qty,
               b.counted_qty - ISNULL(b.wms_qty_sod, 0) AS naive_var_qty,
               CASE WHEN b.wms_qty_sod IS NULL THEN 'MISSING_IN_WMS'
                    WHEN b.counted_qty = b.expected_qty THEN 'MATCH'
                    WHEN ABS(b.counted_qty - b.expected_qty) <= b.expected_qty * b.tolerance_pct THEN 'WITHIN_TOLERANCE'
                    WHEN b.case_pack > 1 AND b.counted_qty > 0
                         AND ABS(b.counted_qty * b.case_pack - b.expected_qty) <= b.case_pack THEN 'UOM_SUSPECT'
                    ELSE 'EXCEPTION' END AS recon_status,
               CASE WHEN b.wms_qty_sod IS NULL THEN 'MISSING_IN_WMS'
                    WHEN b.counted_qty = b.wms_qty_sod THEN 'MATCH'
                    WHEN ABS(b.counted_qty - b.wms_qty_sod) <= b.wms_qty_sod * b.tolerance_pct THEN 'WITHIN_TOLERANCE'
                    WHEN b.case_pack > 1 AND b.counted_qty > 0
                         AND ABS(b.counted_qty * b.case_pack - b.wms_qty_sod) <= b.case_pack THEN 'UOM_SUSPECT'
                    ELSE 'EXCEPTION' END AS naive_status
        FROM base AS b
    )
    INSERT INTO gold.fact_inventory_recon
    SELECT count_id, site_id, item_id, location_id, site_id + '|' + item_id,
           YEAR(count_date) * 10000 + MONTH(count_date) * 100 + DAY(count_date),
           count_ts, abc_class, case_pack, unit_cost, tolerance_pct,
           CAST(wms_qty_sod AS INT), CAST(put_qty AS INT), CAST(pick_qty AS INT), CAST(expected_qty AS INT),
           CAST(erp_qty_sod AS INT), CAST(counted_qty AS INT),
           CAST(naive_var_qty AS INT), CAST(var_qty AS INT),
           CAST(var_qty AS FLOAT) * unit_cost,
           CASE WHEN expected_qty = 0 THEN NULL ELSE ABS(CAST(var_qty AS FLOAT)) / CAST(expected_qty AS FLOAT) END,
           naive_status, recon_status,
           CASE WHEN naive_status NOT IN ('MATCH', 'WITHIN_TOLERANCE')
                 AND recon_status IN ('MATCH', 'WITHIN_TOLERANCE') THEN 1 ELSE 0 END,
           CASE WHEN erp_qty_sod IS NOT NULL AND wms_qty_sod IS NOT NULL AND erp_qty_sod <> wms_qty_sod THEN 1 ELSE 0 END,
           CASE WHEN recon_status IN ('MATCH', 'WITHIN_TOLERANCE') THEN 1 ELSE 0 END
    FROM scored;
END
GO

/* ===========================================================================
   7. Data-quality checks (logged every run to ctl.dq_results)
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_run_dq_checks;
GO
CREATE PROCEDURE etl.usp_run_dq_checks @run_id VARCHAR(100) AS
BEGIN
    DECLARE @ts DATETIME2(6) = SYSUTCDATETIME();
    DECLARE @last_batch DATETIME2(6) = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_receipts);
    DECLARE @last_snap DATE = (SELECT MAX(snapshot_date) FROM silver.wms_onhand);

    WITH checks AS (
        SELECT 'Duplicate receipt rows in latest staging batch (removed by MERGE)' AS check_name,
               'lh_supplychain.stg_wms_receipts' AS table_name, 'WARN' AS severity,
               (SELECT COUNT(*) - COUNT(DISTINCT receipt_id) FROM lh_supplychain.dbo.stg_wms_receipts
                 WHERE _ingested_ts = @last_batch) AS failed_rows
        UNION ALL
        SELECT 'Duplicate pick rows in latest staging batch (removed by MERGE)', 'lh_supplychain.stg_wms_picks', 'WARN',
               (SELECT COUNT(*) - COUNT(DISTINCT pick_id) FROM lh_supplychain.dbo.stg_wms_picks
                 WHERE _ingested_ts = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_wms_picks))
        UNION ALL
        SELECT 'Null business keys in silver.receipt', 'silver.receipt', 'FAIL',
               (SELECT COUNT(*) FROM silver.receipt WHERE receipt_id IS NULL OR site_id IS NULL OR item_id IS NULL)
        UNION ALL
        SELECT 'Duplicate keys in silver.receipt', 'silver.receipt', 'FAIL',
               (SELECT COUNT(*) - COUNT(DISTINCT receipt_id) FROM silver.receipt)
        UNION ALL
        SELECT 'Duplicate keys in silver.pick', 'silver.pick', 'FAIL',
               (SELECT COUNT(*) - COUNT(DISTINCT pick_id) FROM silver.pick)
        UNION ALL
        SELECT 'Negative quantities (receipts, picks, counts)', 'silver.*', 'FAIL',
               (SELECT COUNT(*) FROM silver.receipt WHERE qty < 0)
             + (SELECT COUNT(*) FROM silver.pick WHERE picked_qty < 0)
             + (SELECT COUNT(*) FROM silver.cycle_count WHERE counted_qty < 0)
        UNION ALL
        SELECT 'Future-dated events (> 1 day ahead)', 'silver.receipt / silver.pick', 'FAIL',
               (SELECT COUNT(*) FROM silver.receipt WHERE dock_arrival_ts > DATEADD(DAY, 1, SYSUTCDATETIME()))
             + (SELECT COUNT(*) FROM silver.pick WHERE pick_start_ts > DATEADD(DAY, 1, SYSUTCDATETIME()))
        UNION ALL
        SELECT 'Putaway before dock arrival (excluded from dock-to-stock)', 'silver.receipt', 'WARN',
               (SELECT COUNT(*) FROM silver.receipt WHERE putaway_ts < dock_arrival_ts)
        UNION ALL
        SELECT 'SKUs pending item master (inferred members)', 'silver.item', 'WARN',
               (SELECT COUNT(*) FROM silver.item WHERE is_inferred = 1)
        UNION ALL
        SELECT 'Receipts with no EDI 856 ASN yet', 'silver.receipt', 'WARN',
               (SELECT COUNT(*) FROM silver.receipt AS r
                 WHERE NOT EXISTS (SELECT 1 FROM silver.asn AS a WHERE a.asn_id = r.asn_id))
        UNION ALL
        SELECT 'ERP vs WMS on-hand mismatches (latest snapshot)', 'gold.fact_onhand_snapshot', 'WARN',
               (SELECT COUNT(*) FROM gold.fact_onhand_snapshot WHERE snapshot_date = @last_snap AND erp_wms_diff <> 0)
        UNION ALL
        SELECT 'Rows quarantined in latest ingest batch', 'lh_supplychain.stg_quarantine', 'WARN',
               (SELECT COUNT(*) FROM lh_supplychain.dbo.stg_quarantine
                 WHERE _ingested_ts = (SELECT MAX(_ingested_ts) FROM lh_supplychain.dbo.stg_quarantine)
                   AND _ingested_ts = @last_batch)
        UNION ALL
        SELECT 'Staging receipt keys not present in silver', 'silver.receipt', 'FAIL',
               (SELECT COUNT(DISTINCT s.receipt_id) FROM lh_supplychain.dbo.stg_wms_receipts AS s
                 WHERE NOT EXISTS (SELECT 1 FROM silver.receipt AS r WHERE r.receipt_id = s.receipt_id))
        UNION ALL
        SELECT 'Cycle counts that could not be reconciled (no system snapshot)', 'gold.fact_inventory_recon', 'WARN',
               (SELECT COUNT(*) FROM gold.fact_inventory_recon WHERE recon_status = 'MISSING_IN_WMS')
    )
    INSERT INTO ctl.dq_results (run_id, run_ts, check_name, table_name, failed_rows, severity, status)
    SELECT @run_id, @ts, check_name, table_name, ISNULL(failed_rows, 0), severity,
           CASE WHEN ISNULL(failed_rows, 0) = 0 THEN 'PASS' ELSE severity END
    FROM checks;
END
GO

DROP PROCEDURE IF EXISTS etl.usp_copy_schema_drift_log;
GO
CREATE PROCEDURE etl.usp_copy_schema_drift_log AS
BEGIN
    DECLARE @last DATETIME2(6) = ISNULL((SELECT MAX(detected_ts) FROM ctl.schema_drift_log), '1900-01-01');
    INSERT INTO ctl.schema_drift_log (batch_id, source_name, file_path, column_name, change_type, detail, detected_ts)
    SELECT batch_id, source_name, file_path, column_name, change_type, detail, detected_ts
    FROM lh_supplychain.dbo.ctl_schema_drift_log
    WHERE detected_ts > @last;
END
GO

/* ===========================================================================
   8. Exception review queue - merges the Python exception scores
      (lh_supplychain.py_exception_scores, written by notebook 03) and keeps
      reviewer status across runs.
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_load_exception_queue;
GO
CREATE PROCEDURE etl.usp_load_exception_queue AS
BEGIN
    DECLARE @ts DATETIME2(6) = SYSUTCDATETIME();

    MERGE gold.exception_sku_queue AS t
    USING lh_supplychain.dbo.py_exception_scores AS s
        ON t.site_id = s.site_id AND t.item_id = s.item_id
    WHEN MATCHED THEN UPDATE SET
        t.abc_class = s.abc_class, t.latest_count_id = s.latest_count_id, t.latest_count_date = s.latest_count_date,
        t.latest_status = s.latest_status, t.counts_90d = s.counts_90d, t.exceptions_90d = s.exceptions_90d,
        t.exceptions_last3 = s.exceptions_last3, t.abs_variance_value_90d = s.abs_variance_value_90d,
        t.latest_variance_qty = s.latest_variance_qty, t.latest_variance_value = s.latest_variance_value,
        t.variance_zscore = s.variance_zscore, t.is_chronic = s.is_chronic, t.priority_score = s.priority_score,
        t.priority_band = s.priority_band, t.primary_reason = s.primary_reason,
        t.status = CASE WHEN t.status IN ('Resolved', 'Auto-closed')
                         AND s.latest_count_date > CAST(ISNULL(t.resolved_ts, t.last_updated_ts) AS DATE)
                        THEN 'Open' ELSE t.status END,           -- re-open if a new exception appears after closure
        t.last_updated_ts = @ts
    WHEN NOT MATCHED THEN INSERT (site_id, item_id, site_item_key, abc_class, latest_count_id, latest_count_date,
                                  latest_status, counts_90d, exceptions_90d, exceptions_last3, abs_variance_value_90d,
                                  latest_variance_qty, latest_variance_value, variance_zscore, is_chronic,
                                  priority_score, priority_band, primary_reason, status, assigned_to, review_notes,
                                  first_flagged_ts, last_updated_ts, resolved_ts)
        VALUES (s.site_id, s.item_id, s.site_id + '|' + s.item_id, s.abc_class, s.latest_count_id, s.latest_count_date,
                s.latest_status, s.counts_90d, s.exceptions_90d, s.exceptions_last3, s.abs_variance_value_90d,
                s.latest_variance_qty, s.latest_variance_value, s.variance_zscore, s.is_chronic,
                s.priority_score, s.priority_band, s.primary_reason, 'Open', NULL, NULL,
                @ts, @ts, NULL);

    -- SKUs with no exception in the scoring window are closed automatically
    UPDATE gold.exception_sku_queue
       SET status = 'Auto-closed', resolved_ts = @ts, last_updated_ts = @ts
     WHERE status IN ('Open', 'Under Review')
       AND NOT EXISTS (SELECT 1 FROM lh_supplychain.dbo.py_exception_scores AS s
                        WHERE s.site_id = gold.exception_sku_queue.site_id
                          AND s.item_id = gold.exception_sku_queue.item_id);
END
GO

/* ===========================================================================
   9. Orchestration procedures (called by pipeline pl_daily_load)
   =========================================================================== */
DROP PROCEDURE IF EXISTS etl.usp_log_failure;
GO
CREATE PROCEDURE etl.usp_log_failure @run_id VARCHAR(100), @step_name VARCHAR(100), @message VARCHAR(4000) AS
BEGIN
    INSERT INTO ctl.pipeline_run_log (run_id, step_name, status, message, run_start_ts, run_end_ts)
    VALUES (@run_id, @step_name, 'Failed', LEFT(@message, 4000), SYSUTCDATETIME(), SYSUTCDATETIME());
END
GO

DROP PROCEDURE IF EXISTS etl.usp_run_all;
GO
CREATE PROCEDURE etl.usp_run_all @run_id VARCHAR(100) = NULL AS
BEGIN
    IF @run_id IS NULL SET @run_id = 'manual-' + CONVERT(VARCHAR(30), SYSUTCDATETIME(), 126);
    DECLARE @start DATETIME2(6) = SYSUTCDATETIME();

    INSERT INTO ctl.pipeline_run_log (run_id, step_name, status, message, run_start_ts, run_end_ts)
    VALUES (@run_id, 'warehouse_etl', 'Started', NULL, @start, NULL);

    -- 1) silver: masters first, then facts
    EXEC etl.usp_load_silver_site;
    EXEC etl.usp_load_silver_item;
    EXEC etl.usp_load_silver_receipt;
    EXEC etl.usp_load_silver_asn;
    EXEC etl.usp_load_silver_sales_order_line;
    EXEC etl.usp_load_silver_pick;
    EXEC etl.usp_load_silver_cycle_count;
    EXEC etl.usp_load_silver_onhand;
    EXEC etl.usp_add_inferred_items;
    -- 2) gold star schema
    EXEC etl.usp_build_gold;
    -- 3) reconciliation, drift log, data quality
    EXEC etl.usp_reconcile_inventory;
    EXEC etl.usp_copy_schema_drift_log;
    EXEC etl.usp_run_dq_checks @run_id = @run_id;

    DECLARE @n_rec INT = (SELECT COUNT(*) FROM silver.receipt);
    DECLARE @n_pick INT = (SELECT COUNT(*) FROM silver.pick);
    DECLARE @n_cc INT = (SELECT COUNT(*) FROM silver.cycle_count);
    UPDATE ctl.pipeline_run_log
       SET status = 'Succeeded', run_end_ts = SYSUTCDATETIME(),
           message = 'silver receipts: ' + CAST(@n_rec AS VARCHAR(20)) + ', picks: ' + CAST(@n_pick AS VARCHAR(20))
                   + ', cycle counts: ' + CAST(@n_cc AS VARCHAR(20))
     WHERE run_id = @run_id AND step_name = 'warehouse_etl';
END
GO

-- ---------------------------------------------------------------------------
-- 10. First load + quick look at the results
-- ---------------------------------------------------------------------------
EXEC etl.usp_run_all @run_id = 'initial-build';
GO

SELECT 'receipts' AS tbl, COUNT(*) AS row_count FROM gold.fact_receipt
UNION ALL SELECT 'picks', COUNT(*) FROM gold.fact_pick
UNION ALL SELECT 'order lines', COUNT(*) FROM gold.fact_order_line
UNION ALL SELECT 'cycle counts reconciled', COUNT(*) FROM gold.fact_inventory_recon
UNION ALL SELECT 'onhand snapshot rows', COUNT(*) FROM gold.fact_onhand_snapshot;

SELECT recon_status, COUNT(*) AS counts FROM gold.fact_inventory_recon GROUP BY recon_status;

SELECT CAST(100.0 * SUM(CASE WHEN naive_status IN ('MATCH','WITHIN_TOLERANCE') THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(5,1)) AS naive_accuracy_pct,
       CAST(100.0 * SUM(is_accurate) / COUNT(*) AS DECIMAL(5,1)) AS timing_adjusted_accuracy_pct
FROM gold.fact_inventory_recon;

SELECT check_name, failed_rows, status FROM ctl.dq_results WHERE run_id = 'initial-build' ORDER BY status, check_name;
