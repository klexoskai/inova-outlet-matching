-- Add vectors for the Inova master outlet name and address.
-- The task is idempotent: existing vectors are preserved and only missing vectors are generated.

CREATE OR REPLACE TASK APPS.OUTLET_MATCHING.TASK_PRECOMPUTE_INOVA_MASTER_EMBEDDINGS
    SCHEDULE = 'USING CRON 30 0 * * * UTC'
    WAREHOUSE = DEV_WH_XS
AS
BEGIN
    ALTER TABLE APPS.OUTLET_MATCHING.INOVA_MASTER
        ADD COLUMN IF NOT EXISTS NAME_VECTOR VECTOR(FLOAT, 768);

    ALTER TABLE APPS.OUTLET_MATCHING.INOVA_MASTER
        ADD COLUMN IF NOT EXISTS ADDRESS_VECTOR VECTOR(FLOAT, 768);

    UPDATE APPS.OUTLET_MATCHING.INOVA_MASTER
    SET
        NAME_VECTOR = AI_EMBED(
            'snowflake-arctic-embed-m-v1.5',
            COALESCE("ShipTo Name", '')
        ),
        ADDRESS_VECTOR = AI_EMBED(
            'snowflake-arctic-embed-m-v1.5',
            COALESCE("ShipTo Combined", '')
        )
    WHERE NAME_VECTOR IS NULL
       OR ADDRESS_VECTOR IS NULL;
END;

ALTER TASK APPS.OUTLET_MATCHING.TASK_PRECOMPUTE_INOVA_MASTER_EMBEDDINGS RESUME;

-- Ad hoc test run: execute the task once immediately, without waiting for its schedule.
-- EXECUTE TASK APPS.OUTLET_MATCHING.TASK_PRECOMPUTE_INOVA_MASTER_EMBEDDINGS;
