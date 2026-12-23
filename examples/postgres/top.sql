SELECT sensor, value
FROM readings
ORDER BY value DESC, id
LIMIT 2;
