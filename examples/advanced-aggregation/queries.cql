-- Copyright (C) 2026, Ferrosa, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

USE sensor_analytics;

-- Per-sensor temperature readings (raw data).
SELECT sensor_id, ts, temperature, confidence
FROM sensor_readings
WHERE sensor_id = 'sensor-001';

-- Per-sensor priority with default fallback.
-- (UDF coalesce() requires WASM registration; using raw column for now.)
SELECT sensor_id, priority, default_priority
FROM sensor_readings
WHERE sensor_id = 'sensor-001';

-- Built-in aggregation: average temperature per sensor.
SELECT avg(temperature)
FROM sensor_readings
WHERE sensor_id = 'sensor-001';

-- Built-in aggregation: bounded temperature range sample across sensors.
SELECT min(temperature), max(temperature), avg(temperature), count(temperature)
FROM sensor_readings
LIMIT 100;
