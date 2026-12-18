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

USE social;

-- Find people in a city (secondary index scan)
SELECT name, age FROM person WHERE city = 'San Francisco';

-- Find who Alice follows (partition key lookup)
SELECT target_id, since FROM follows
WHERE source_id = aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa;

-- Find posts by a specific author (secondary index on author_id)
SELECT content, created_at FROM post
WHERE author_id = aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa;

-- Find technology companies (secondary index on industry)
SELECT name, city, founded_year FROM company
WHERE industry = 'Technology';

-- Find who follows Alice (reverse lookup)
SELECT source_id, since FROM follows
WHERE target_id = aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa
ALLOW FILTERING;
