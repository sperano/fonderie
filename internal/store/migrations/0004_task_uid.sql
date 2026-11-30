-- The UID of a build's current Task, which Lucarne's run links name; NULL
-- before the Task is created and for builds started by an earlier release.
ALTER TABLE builds ADD COLUMN task_uid text;
