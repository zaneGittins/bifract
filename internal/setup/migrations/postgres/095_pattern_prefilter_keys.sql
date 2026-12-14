-- The regex key columns of a pattern list ClickHouse compiled for multiMatchAny.
ALTER TABLE dictionaries ADD COLUMN IF NOT EXISTS pattern_prefilter_keys JSONB NOT NULL DEFAULT '[]';
