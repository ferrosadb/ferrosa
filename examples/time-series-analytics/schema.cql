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

CREATE KEYSPACE IF NOT EXISTS market_data WITH replication = {
    'class': 'SimpleStrategy', 'replication_factor': 3
};

USE market_data;

CREATE TABLE IF NOT EXISTS ticks (
    symbol     text,
    trade_date date,
    trade_time timestamp,
    price      decimal,
    volume     bigint,
    exchange   text,
    PRIMARY KEY ((symbol, trade_date), trade_time)
) WITH CLUSTERING ORDER BY (trade_time DESC);

CREATE TABLE IF NOT EXISTS candles_1m (
    symbol      text,
    candle_date date,
    candle_time timestamp,
    open_price  decimal,
    high_price  decimal,
    low_price   decimal,
    close_price decimal,
    volume      bigint,
    trade_count int,
    PRIMARY KEY ((symbol, candle_date), candle_time)
) WITH CLUSTERING ORDER BY (candle_time DESC);

CREATE TABLE IF NOT EXISTS daily_summary (
    symbol       text,
    trade_date   date,
    open_price   decimal,
    high_price   decimal,
    low_price    decimal,
    close_price  decimal,
    total_volume bigint,
    trade_count  int,
    vwap         decimal,
    PRIMARY KEY (symbol, trade_date)
) WITH CLUSTERING ORDER BY (trade_date DESC);
