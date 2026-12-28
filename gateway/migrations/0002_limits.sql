-- Sign-in and sign-up attempts, counted per email and per client address.
CREATE TABLE auth_attempts (
    bucket text NOT NULL,
    at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX auth_attempts_bucket ON auth_attempts (bucket, at);
CREATE INDEX auth_attempts_at ON auth_attempts (at);
