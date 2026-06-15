CREATE TABLE IF NOT EXISTS test_data (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    data TEXT
);

-- Insert 100,000 rows to ensure the table spans multiple physical heap pages
INSERT INTO test_data (data)
SELECT md5(random()::text)
FROM generate_series(1, 100000);
