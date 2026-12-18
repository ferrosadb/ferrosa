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

USE gaming;

-- Look up PixelQueen's profile
SELECT display_name, level, xp, wins, losses, kill_death_ratio, last_login
FROM players
WHERE player_id = c3c3c3c3-c3c3-c3c3-c3c3-c3c3c3c3c3c3;

-- ShadowFox's last 5 matches
SELECT match_time, kills, deaths, assists, score, result
FROM player_matches
WHERE player_id = a1a1a1a1-a1a1-a1a1-a1a1-a1a1a1a1a1a1
LIMIT 5;

-- Top 10 players in ranked mode
SELECT rank, username, score
FROM leaderboard
WHERE game_mode = 'ranked'
LIMIT 10;

-- Last 5 ranked matches
SELECT started_at, map_name, duration_seconds, players
FROM matches
WHERE game_mode = 'ranked'
LIMIT 5;

-- StarBreaker's win/loss record
SELECT display_name, wins, losses, kill_death_ratio
FROM players
WHERE player_id = e5e5e5e5-e5e5-e5e5-e5e5-e5e5e5e5e5e5;

-- PixelQueen won another match: increment wins and XP
UPDATE players
SET wins = 446,
    xp = 277400,
    kill_death_ratio = 2.36,
    last_login = '2026-03-18 01:15:00'
WHERE player_id = c3c3c3c3-c3c3-c3c3-c3c3-c3c3c3c3c3c3;
