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

USE messaging;

-- Fetch recent messages in a conversation (newest first)
SELECT sender, body, message_type
FROM messages
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440001
LIMIT 5;

-- List a user's conversations (inbox view)
SELECT conversation_name, last_message_at, unread_count
FROM user_conversations
WHERE user_id = 'alice';

-- Get conversation details
SELECT name, created_at, participants, is_group
FROM conversations
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440002;

-- Paginate through older messages (first page)
SELECT message_id, sender, body
FROM messages
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440002
LIMIT 5;

-- Paginate through older messages (next page using cursor)
SELECT message_id, sender, body
FROM messages
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440002
  AND message_id < b4f4a940-e29b-11ef-8001-000000000004
LIMIT 5;

-- Count messages in a conversation
SELECT COUNT(*)
FROM messages
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440001;

-- Verify unread counts after mark-as-read
SELECT conversation_name, unread_count
FROM user_conversations
WHERE user_id = 'alice';

-- View conversation participants
SELECT name, participants
FROM conversations
WHERE conversation_id = 550e8400-e29b-41d4-a716-446655440002;
