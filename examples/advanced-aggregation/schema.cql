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

CREATE KEYSPACE IF NOT EXISTS sensor_analytics WITH replication = {
    'class': 'SimpleStrategy', 'replication_factor': 1
};

USE sensor_analytics;

CREATE TABLE IF NOT EXISTS sensor_readings (
    sensor_id        text,
    ts               timestamp,
    temperature      double,
    confidence       double,
    priority         int,
    default_priority int,
    PRIMARY KEY (sensor_id, ts)
) WITH CLUSTERING ORDER BY (ts DESC);

-- -----------------------------------------------------------------------
-- User-Defined Functions (UDFs)
--
-- Scalar UDFs (to_celsius, coalesce) are implemented as WASM Component
-- Model crates under guest/ and guest-coalesce/. The UDF query-time
-- execution pipeline is validated by 74 unit tests in ferrosa-udf.
--
-- Embedding hex-encoded WASM in CQL is deferred until the storage engine
-- supports large cell values (>64KB) without SSTable corruption.
-- -----------------------------------------------------------------------
