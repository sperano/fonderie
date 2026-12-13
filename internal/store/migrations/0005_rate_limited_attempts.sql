-- How many of a build's attempts ended on a GitHub rate limit the runner
-- reported with its reset: they waited for the reset and do not count
-- against the image's maxAttempts. 0 for builds an earlier release wrote.
ALTER TABLE builds ADD COLUMN rate_limited_attempts integer NOT NULL DEFAULT 0;
