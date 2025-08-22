-- Migration: Create sync_check_status table
-- Created: 2025-08-22

CREATE TABLE IF NOT EXISTS sync_check_status (
    id UUID PRIMARY KEY,
    checked_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_spam_data_at TIMESTAMP WITH TIME ZONE,
    processed_at TIMESTAMP WITH TIME ZONE,
    has_new_spam_data BOOLEAN NOT NULL DEFAULT FALSE,
    new_spam_data_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

-- Create index for efficient queries by checked_at
CREATE INDEX IF NOT EXISTS idx_sync_check_status_checked_at ON sync_check_status(checked_at DESC);

-- Create index for efficient queries by last_spam_data_at
CREATE INDEX IF NOT EXISTS idx_sync_check_status_last_spam_data_at ON sync_check_status(last_spam_data_at DESC);

-- Create index for efficient queries by processed_at
CREATE INDEX IF NOT EXISTS idx_sync_check_status_processed_at ON sync_check_status(processed_at DESC);

-- Create a function to update the updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Create trigger to automatically update updated_at
CREATE TRIGGER update_sync_check_status_updated_at 
    BEFORE UPDATE ON sync_check_status 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();

-- Insert initial record if table is empty
INSERT INTO sync_check_status (id, checked_at, last_spam_data_at, processed_at, has_new_spam_data, new_spam_data_count, created_at, updated_at)
SELECT 
    gen_random_uuid(),
    NOW(),
    NULL,
    NOW(),
    FALSE,
    0,
    NOW(),
    NOW()
WHERE NOT EXISTS (SELECT 1 FROM sync_check_status);
