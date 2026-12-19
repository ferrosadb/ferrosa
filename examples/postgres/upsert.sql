INSERT INTO readings (id, sensor, value) VALUES (2, 'east', 15)
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value
RETURNING id, value;
