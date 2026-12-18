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

USE market_data;

-- Get the latest trades for a stock
SELECT trade_time, price, volume, exchange
FROM ticks
WHERE symbol = 'AAPL'
  AND trade_date = '2024-06-15'
LIMIT 10;

-- Price history for a time window
SELECT trade_time, price, volume, exchange
FROM ticks
WHERE symbol = 'AAPL'
  AND trade_date = '2024-06-15'
  AND trade_time >= '2024-06-15 09:30:00'
  AND trade_time <= '2024-06-15 09:32:00';

-- OHLC candles for charting
SELECT candle_time, open_price, high_price, low_price, close_price, volume
FROM candles_1m
WHERE symbol = 'AAPL'
  AND candle_date = '2024-06-15';

-- Compare candles across stocks: AAPL
SELECT candle_time, open_price, close_price, volume
FROM candles_1m
WHERE symbol = 'AAPL'
  AND candle_date = '2024-06-15';

-- Compare candles across stocks: MSFT
SELECT candle_time, open_price, close_price, volume
FROM candles_1m
WHERE symbol = 'MSFT'
  AND candle_date = '2024-06-15';

-- Volume analysis for MSFT
SELECT candle_time, volume, trade_count
FROM candles_1m
WHERE symbol = 'MSFT'
  AND candle_date = '2024-06-15';

-- Multi-day price history
SELECT trade_date, open_price, close_price, total_volume, vwap
FROM daily_summary
WHERE symbol = 'AAPL';
