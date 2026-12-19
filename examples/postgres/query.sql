SELECT sensor, count(*) AS samples, max(value) AS peak
FROM readings
WHERE value IS NOT NULL
GROUP BY sensor
ORDER BY sensor;
