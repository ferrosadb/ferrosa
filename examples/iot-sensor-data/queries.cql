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

USE iot;

-- Get the 5 most recent readings from a device
SELECT * FROM sensor_readings
WHERE device_id = 'temp-sensor-001'
LIMIT 5;

-- Query a time range
SELECT device_id, reading_time, value, unit
FROM sensor_readings
WHERE device_id = 'temp-sensor-001'
  AND reading_time >= '2024-01-15 08:00:00'
  AND reading_time <= '2024-01-15 12:00:00';

-- Dashboard overview: latest reading per device
SELECT * FROM latest_reading;

-- Count readings for a device
SELECT COUNT(*) FROM sensor_readings
WHERE device_id = 'temp-sensor-001';

-- Find readings in a time range (for threshold analysis in application)
SELECT reading_time, value
FROM sensor_readings
WHERE device_id = 'humidity-sensor-002'
  AND reading_time >= '2024-01-15 06:00:00'
  AND reading_time <= '2024-01-15 12:00:00';

-- Query bucketed table for a single day
SELECT * FROM sensor_readings_bucketed
WHERE device_id = 'temp-sensor-001'
  AND reading_date = '2024-01-15'
LIMIT 10;
