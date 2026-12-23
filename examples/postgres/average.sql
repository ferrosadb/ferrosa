SELECT id, value
FROM readings
WHERE value > (SELECT avg(value) FROM readings)
ORDER BY id;
