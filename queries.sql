-- 1. Latest reading for each device.
SELECT DISTINCT ON (device_id)
    device_id,
    city,
    ward,
    observed_at,
    pm25,
    pm10,
    no2,
    temperature_c
FROM readings
ORDER BY device_id, observed_at DESC;


-- 2. Average and maximum PM2.5 per city per UTC day.
SELECT
    city,
    (observed_at AT TIME ZONE 'UTC')::date AS day,
    ROUND(AVG(pm25)::numeric, 2) AS average_pm25,
    MAX(pm25) AS maximum_pm25
FROM readings
GROUP BY city, (observed_at AT TIME ZONE 'UTC')::date
ORDER BY day, city;


-- 3. Device or devices with the highest average PM2.5 in each city.
WITH device_averages AS (
    SELECT city, device_id, AVG(pm25) AS average_pm25
    FROM readings
    GROUP BY city, device_id
),
ranked_devices AS (
    SELECT
        city,
        device_id,
        average_pm25,
        RANK() OVER (
            PARTITION BY city
            ORDER BY average_pm25 DESC
        ) AS city_rank
    FROM device_averages
)
SELECT city, device_id, average_pm25
FROM ranked_devices
WHERE city_rank = 1
ORDER BY city;


-- 4. Gaps longer than 30 minutes between consecutive readings from a device.
WITH ordered_readings AS (
    SELECT
        device_id,
        observed_at AS gap_end,
        LAG(observed_at) OVER (
            PARTITION BY device_id
            ORDER BY observed_at
        ) AS gap_start
    FROM readings
)
SELECT
    device_id,
    gap_start,
    gap_end,
    gap_end - gap_start AS gap_length
FROM ordered_readings
WHERE gap_start IS NOT NULL
  AND gap_end - gap_start > INTERVAL '30 minutes'
ORDER BY gap_length DESC, device_id;


-- 5. Devices with no reading in the last two hours of the dataset.
WITH dataset_end AS (
    SELECT MAX(observed_at) AS latest_time
    FROM readings
),
devices AS (
    SELECT DISTINCT device_id
    FROM readings
)
SELECT devices.device_id, dataset_end.latest_time
FROM devices
CROSS JOIN dataset_end
WHERE NOT EXISTS (
    SELECT 1
    FROM readings
    WHERE readings.device_id = devices.device_id
      AND readings.observed_at >= dataset_end.latest_time - INTERVAL '2 hours'
)
ORDER BY devices.device_id;