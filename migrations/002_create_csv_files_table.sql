-- Migration: Create sync_csv_files table
-- Created: 2025-08-22
-- Purpose: Store metadata about CSV files from VLO API

CREATE TABLE IF NOT EXISTS sync_csv_files (
    id UUID PRIMARY KEY,
    sync_check_id UUID NOT NULL REFERENCES sync_check_status(id),
    name VARCHAR(255) NOT NULL,
    last_modified TIMESTAMP WITH TIME ZONE NOT NULL,
    download_url TEXT NOT NULL,
    process_status VARCHAR(20) NOT NULL DEFAULT 'waiting' CHECK (process_status IN ('waiting', 'processing', 'processed', 'error')),
    row_count INTEGER DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_sync_csv_files_sync_check_id ON sync_csv_files(sync_check_id);
CREATE INDEX IF NOT EXISTS idx_sync_csv_files_process_status ON sync_csv_files(process_status);
CREATE INDEX IF NOT EXISTS idx_sync_csv_files_created_at ON sync_csv_files(created_at);
CREATE INDEX IF NOT EXISTS idx_sync_csv_files_last_modified ON sync_csv_files(last_modified);

-- Create a function to update the updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Create trigger to automatically update updated_at
CREATE TRIGGER update_sync_csv_files_updated_at 
    BEFORE UPDATE ON sync_csv_files 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();
