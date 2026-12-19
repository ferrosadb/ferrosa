SELECT id, sensor
FROM readings
WHERE value BETWEEN 10 AND 14
ORDER BY id;
