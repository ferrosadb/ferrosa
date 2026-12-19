SELECT id, CASE WHEN value >= 14 THEN 'high' ELSE 'normal' END AS band
FROM readings
ORDER BY id;
