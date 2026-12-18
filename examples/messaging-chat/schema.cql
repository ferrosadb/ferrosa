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

CREATE KEYSPACE IF NOT EXISTS messaging
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

USE messaging;

CREATE TABLE IF NOT EXISTS conversations (
    conversation_id uuid PRIMARY KEY,
    name            text,
    created_at      timestamp,
    participants    set<text>,
    is_group        boolean
);

CREATE TABLE IF NOT EXISTS messages (
    conversation_id uuid,
    message_id      timeuuid,
    sender          text,
    body            text,
    message_type    text,
    PRIMARY KEY (conversation_id, message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);

CREATE TABLE IF NOT EXISTS user_conversations (
    user_id           text,
    last_message_at   timestamp,
    conversation_id   uuid,
    conversation_name text,
    unread_count      int,
    PRIMARY KEY (user_id, last_message_at, conversation_id)
) WITH CLUSTERING ORDER BY (last_message_at DESC);
