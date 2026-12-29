-- ============================================================================
-- PROJECT: Fleet Telemetry & Thermal Monitoring Pipeline (Synthetic Demo)
-- TOOLS: Databricks, Spark SQL, Delta Lake
-- DESCRIPTION: Demonstrates Delta table creation, analytical queries, and 
--              incremental upsert (MERGE) logic using synthetic sensor data.
-- ============================================================================

-- 1. Create a Delta Table for Synthetic Vehicle Sensor Readings
CREATE OR REPLACE TABLE fleet_thermal_metrics (
    vehicle_id STRING,
    region STRING,
    coolant_temp_c DOUBLE,
    oil_pressure_psi DOUBLE,
    engine_rpm INT,
    recorded_at TIMESTAMP
)
USING DELTA;

-- 2. Insert Initial Sample Telemetry Records
INSERT INTO fleet_thermal_metrics VALUES
    ('VH-1001', 'North', 88.5, 42.0, 1850, TIMESTAMP '2026-01-10 08:00:00'),
    ('VH-1002', 'South', 94.2, 39.5, 2100, TIMESTAMP '2026-01-10 08:05:00'),
    ('VH-1003', 'West',  103.8, 35.0, 2600, TIMESTAMP '2026-01-10 08:10:00'),
    ('VH-1004', 'North', 86.0, 44.1, 1700, TIMESTAMP '2026-01-10 08:15:00'),
    ('VH-1005', 'East',  99.4, 37.8, 2400, TIMESTAMP '2026-01-10 08:20:00');

-- 3. Analytical Query: Flag High-Temperature Anomalies by Region
SELECT 
    region,
    COUNT(vehicle_id) AS total_vehicles,
    ROUND(AVG(coolant_temp_c), 2) AS avg_coolant_temp,
    SUM(CASE WHEN coolant_temp_c > 100.0 THEN 1 ELSE 0 END) AS overheat_alerts
FROM fleet_thermal_metrics
GROUP BY region
ORDER BY avg_coolant_temp DESC;

-- 4. Incremental Update (UPSERT) Using Delta Lake MERGE
CREATE OR REPLACE TEMP VIEW incoming_telemetry_batch AS
SELECT * FROM VALUES
    ('VH-1003', 'West',  91.0, 41.2, 1900, TIMESTAMP '2026-01-10 09:00:00'), -- Updated reading
    ('VH-1006', 'South', 89.7, 43.0, 1800, TIMESTAMP '2026-01-10 09:05:00')  -- New vehicle
AS t(vehicle_id, region, coolant_temp_c, oil_pressure_psi, engine_rpm, recorded_at);

MERGE INTO fleet_thermal_metrics AS target
USING incoming_telemetry_batch AS source
ON target.vehicle_id = source.vehicle_id
WHEN MATCHED THEN
    UPDATE SET 
        target.coolant_temp_c = source.coolant_temp_c,
        target.oil_pressure_psi = source.oil_pressure_psi,
        target.engine_rpm = source.engine_rpm,
        target.recorded_at = source.recorded_at
WHEN NOT MATCHED THEN
    INSERT *;

-- 5. Verify Final Updated Table State
SELECT * FROM fleet_thermal_metrics ORDER BY vehicle_id;
