CREATE TABLE stations (sensor text PRIMARY KEY, city text);
INSERT INTO stations (sensor, city) VALUES ('east', 'Boston'), ('west', 'Reno');

SELECT r.id, s.city
FROM readings AS r
JOIN stations AS s ON r.sensor = s.sensor
ORDER BY r.id;
