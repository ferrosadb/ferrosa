BEGIN;
UPDATE readings SET value = 20 WHERE id = 2;
SELECT value FROM readings WHERE id = 2;
ROLLBACK;
SELECT value FROM readings WHERE id = 2;
