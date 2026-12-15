ALTER TABLE turmeric.network ADD COLUMN IF NOT EXISTS interaction_id String DEFAULT '';
ALTER TABLE turmeric.errors ADD COLUMN IF NOT EXISTS interaction_id String DEFAULT '';
