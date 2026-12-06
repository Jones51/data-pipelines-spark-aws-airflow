-- Source table for the bookings_postgres_pipeline DAG.
-- booking_time is stored in UTC.
CREATE TABLE IF NOT EXISTS bookings (
    booking_id   SERIAL PRIMARY KEY,
    listing_id   INTEGER     NOT NULL,
    user_id      INTEGER     NOT NULL,
    booking_time TIMESTAMP   NOT NULL,
    status       VARCHAR(20) NOT NULL
);
