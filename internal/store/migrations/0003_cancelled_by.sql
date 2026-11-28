-- Who cancelled a build, as the API was told (vigie forwards the
-- Authentik user); NULL when not cancelled or not said.
ALTER TABLE builds ADD COLUMN cancelled_by text;
