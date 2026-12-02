-- Demo data: one concert with 600 seats in three price zones.
--   make seed

WITH concert AS (
    INSERT INTO events (name, venue, starts_at)
    VALUES ('Midnight Echoes: Live in Bangkok', 'Riverside Arena, Bangkok', '2027-03-20 19:00:00+07')
    RETURNING id
)
INSERT INTO seats (event_id, section, row_label, seat_number, price_satang)
SELECT concert.id, zone.section, chr(64 + row_no), seat_no, zone.price_satang
FROM concert,
     (VALUES ('A', 650000), ('B', 450000), ('C', 250000)) AS zone (section, price_satang),
     generate_series(1, 10) AS row_no,
     generate_series(1, 20) AS seat_no;

SELECT id, name FROM events ORDER BY id DESC LIMIT 1;
