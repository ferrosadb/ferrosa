SELECT sensor, count(*) AS samples
FROM readings
GROUP BY sensor
HAVING count(*) > 1
ORDER BY sensor;
