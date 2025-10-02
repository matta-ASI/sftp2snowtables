# sftp2snowtables
The solution creates the procedure to transfer text files with double pipe delimiter to tables in an automated manner without the need for an intermediate storage component all with native snowflake services 

# Snowflake Native SFTP Data Ingestion Guide
## Automated Daily Processing of 50+ Double-Pipe Delimited Files

**Version:** 1.0  
**Last Updated:** October 2025  
**Author:** Data Engineering Documentation

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Prerequisites](#prerequisites)
4. [Implementation Steps](#implementation-steps)
5. [Storage Locations](#storage-locations)
6. [Monitoring & Troubleshooting](#monitoring--troubleshooting)
7. [Performance Optimization](#performance-optimization)
8. [Complete Code Repository](#complete-code-repository)

---

## Overview

### Problem Statement
- 50+ text files with double-pipe (`||`) delimiters dropped daily to SFTP
- Files range from MBs to GBs in size
- Need automated daily ingestion without external blob storage
- Requirement: Use only Snowflake native services

### Solution
A fully automated, Snowflake-native pipeline that:
- Connects directly to SFTP using External Network Access
- Transfers files to Snowflake Internal Stage (no external storage needed)
- Loads data into target tables using scheduled tasks
- Includes monitoring, error handling, and cleanup

---

## Architecture

### High-Level Data Flow

```
┌──────────────────────────────────────────────────────────────────────┐
│                          DAILY DATA FLOW                              │
└──────────────────────────────────────────────────────────────────────┘

┌─────────────────┐
│   SFTP Server   │  50+ text files dropped daily
│   (External)    │  Format: Double-pipe delimited (||)
│                 │  Size: MBs to GBs per file
└────────┬────────┘
         │
         │ (1) Python UDF via External Network Access
         │     Executes: load_files_from_sftp()
         │
         ↓
┌─────────────────────────────────────────────────────────────┐
│        Snowflake Internal Stage (@raw_files_stage)          │
│        ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━      │
│                                                               │
│  Storage: Snowflake-managed cloud storage                    │
│  Location: @raw_files_stage/daily_files/YYYY/MM/DD/         │
│  Files: customer_20250101.txt, product_20250101.txt, ...    │
│  Retention: 7 days (configurable)                            │
│  Cost: ~$23/TB/month                                         │
│                                                               │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       │ (2) COPY INTO commands
                       │     File Format: double_pipe_format
                       │
                       ↓
┌─────────────────────────────────────────────────────────────┐
│              Snowflake Tables (Final Destination)            │
│              ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━              │
│                                                               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │customer_data │  │ product_data │  │  order_data  │      │
│  │              │  │              │  │              │      │
│  │ Streams ↓    │  │ Streams ↓    │  │ Streams ↓    │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
│                                                               │
│  ... (50+ tables total)                                      │
│                                                               │
└───────────────────────────────────────────────────────────────┘
```

### Task Dependency DAG

```
┌────────────────────────────────────────────────────────────────┐
│                    SNOWFLAKE TASK DAG                          │
└────────────────────────────────────────────────────────────────┘

                    ┌──────────────────────┐
                    │ daily_sftp_load_task │
                    │ Schedule: Daily 2 AM │
                    │ Action: SFTP → Stage │
                    └──────────┬───────────┘
                               │
                               │ AFTER dependency
                               │
        ┌──────────────────────┼──────────────────────┐
        │                      │                      │
        ↓                      ↓                      ↓
┌───────────────┐      ┌───────────────┐     ┌───────────────┐
│ load_customer │      │ load_product  │ ... │ load_order    │
│ _data_task    │      │ _data_task    │     │ _data_task    │
│               │      │               │     │               │
│ COPY INTO     │      │ COPY INTO     │     │ COPY INTO     │
│ customer_data │      │ product_data  │     │ order_data    │
└───────┬───────┘      └───────┬───────┘     └───────┬───────┘
        │                      │                      │
        └──────────────────────┼──────────────────────┘
                               │
                               │ AFTER all loads complete
                               │
                               ↓
                    ┌──────────────────────┐
                    │ cleanup_processed_   │
                    │ files_task           │
                    │                      │
                    │ Action: Archive &    │
                    │ Remove old files     │
                    └──────────────────────┘
```

### Component Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                   SNOWFLAKE COMPONENTS                         │
└────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│ External Network Access Layer                                │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  Secret      │  │ Network Rule │  │ External     │     │
│  │ (SSH Key/    │→ │ (SFTP Host:  │→ │ Access       │     │
│  │  Password)   │  │  Port)       │  │ Integration  │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Python UDF Layer                                             │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  │
│  ┌──────────────────────────────────────────────────┐      │
│  │ load_files_from_sftp()                           │      │
│  │  - Connects to SFTP via pysftp                   │      │
│  │  - Downloads files to /tmp/                      │      │
│  │  - Uploads to Snowflake stage                    │      │
│  │  - Returns JSON with transfer stats              │      │
│  └──────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Storage Layer                                                │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  │
│  ┌──────────────────────────────────────────────────┐      │
│  │ Internal Stages                                  │      │
│  │  - @raw_files_stage (landing zone)               │      │
│  │  - @archive_stage (optional backup)              │      │
│  │                                                   │      │
│  │ File Format                                      │      │
│  │  - double_pipe_format (|| delimiter)             │      │
│  └──────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Data Processing Layer                                        │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  Tables      │  │  Streams     │  │  Tasks       │     │
│  │  (50+ types) │→ │  (CDC)       │→ │  (Schedule)  │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Monitoring Layer                                             │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  │
│  ┌──────────────────────────────────────────────────┐      │
│  │ Logging Tables                                   │      │
│  │  - sftp_load_log (transfer results)              │      │
│  │  - copy_history (COPY INTO results)              │      │
│  │  - TASK_HISTORY() (task execution)               │      │
│  └──────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────┘
```

---

## Prerequisites

### 1. Snowflake Account Requirements
- Snowflake account with ACCOUNTADMIN or SYSADMIN privileges
- External Network Access feature enabled (Public Preview in AWS, Private Preview in Azure)
- Warehouse for compute (recommend MEDIUM or LARGE for GB files)

### 2. SFTP Server Requirements
- SFTP server accessible from internet (not behind firewall)
- Authentication method:
  - **Option A:** SSH private/public key pair (recommended)
  - **Option B:** Username/password
- Host, port, and directory path information

### 3. Network Requirements
- Snowflake must be able to connect to SFTP server on port 22 (or custom port)
- No firewall blocking Snowflake's egress traffic

### 4. Data Requirements
- File format: Double-pipe (`||`) delimited text files
- File naming convention (for pattern matching)
- Understanding of file schemas (column definitions)

---

## Implementation Steps

### Step 1: Create Database and Schema

```sql
-- Create infrastructure
USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS data_ingestion
    COMMENT = 'Database for SFTP data ingestion pipeline';

CREATE SCHEMA IF NOT EXISTS data_ingestion.sftp_pipeline
    COMMENT = 'Schema for SFTP pipeline objects';

USE SCHEMA data_ingestion.sftp_pipeline;

-- Create or use existing warehouse
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WAREHOUSE_SIZE = 'MEDIUM'
    AUTO_SUSPEND = 300
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Warehouse for data ingestion tasks';

USE WAREHOUSE COMPUTE_WH;
```

### Step 2: Setup External Network Access

#### Option A: Using SSH Private Key (Recommended)

```sql
-- Create secret with SSH private key
CREATE OR REPLACE SECRET sftp_credentials
    TYPE = password
    USERNAME = 'your_sftp_username'
    PASSWORD = '-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAACFwAAAAdzc2gtcn
... (your complete private key content) ...
-----END OPENSSH PRIVATE KEY-----'
    COMMENT = 'SFTP credentials using SSH private key';
```

#### Option B: Using Password

```sql
-- Create secret with password
CREATE OR REPLACE SECRET sftp_credentials
    TYPE = password
    USERNAME = 'your_sftp_username'
    PASSWORD = 'your_secure_password'
    COMMENT = 'SFTP credentials using password';
```

#### Create Network Rule and Integration

```sql
-- Create network rule for SFTP server
CREATE OR REPLACE NETWORK RULE sftp_network_rule
    TYPE = HOST_PORT
    VALUE_LIST = ('your.sftp.server.com:22')  -- Change to your SFTP server
    MODE = EGRESS
    COMMENT = 'Network rule for SFTP server access';

-- Create external access integration
CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION sftp_external_access
    ALLOWED_NETWORK_RULES = (sftp_network_rule)
    ALLOWED_AUTHENTICATION_SECRETS = (sftp_credentials)
    ENABLED = true
    COMMENT = 'External access integration for SFTP';

-- Verify integration
SHOW INTEGRATIONS LIKE 'sftp_external_access';
```

### Step 3: Create File Format and Stages

```sql
-- Create file format for double-pipe delimited files
CREATE OR REPLACE FILE FORMAT double_pipe_format
    TYPE = 'CSV'
    COMPRESSION = 'AUTO'
    FIELD_DELIMITER = '||'
    RECORD_DELIMITER = '\n'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    ESCAPE = 'NONE'
    ESCAPE_UNENCLOSED_FIELD = '\134'
    DATE_FORMAT = 'AUTO'
    TIMESTAMP_FORMAT = 'AUTO'
    NULL_IF = ('NULL', 'null', '', '\\N')
    COMMENT = 'File format for double-pipe delimited files';

-- Create internal stage for raw files
CREATE OR REPLACE STAGE raw_files_stage
    FILE_FORMAT = double_pipe_format
    DIRECTORY = (ENABLE = TRUE)
    COMMENT = 'Internal stage for raw SFTP files';

-- Create internal stage for archive (optional)
CREATE OR REPLACE STAGE archive_stage
    COMMENT = 'Archive stage for processed files';

-- Verify stages
SHOW STAGES;
```

### Step 4: Create Python Procedure for SFTP Transfer

```sql
CREATE OR REPLACE PROCEDURE load_files_from_sftp(
    stage_name STRING,
    stage_directory STRING,
    sftp_remote_path STRING,
    file_pattern STRING,
    sftp_server STRING,
    sftp_port INTEGER,
    use_private_key BOOLEAN
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = 3.8
HANDLER = 'transfer_files'
EXTERNAL_ACCESS_INTEGRATIONS = (sftp_external_access)
PACKAGES = ('snowflake-snowpark-python', 'pysftp', 're2')
SECRETS = ('cred' = sftp_credentials)
COMMENT = 'Transfer files from SFTP to Snowflake internal stage'
AS
$$
import _snowflake
import pysftp
import re
import os
import json
from datetime import datetime

def transfer_files(session, stage_name, stage_directory, remote_path, 
                   pattern, sftp_server, port, use_private_key):
    """
    Transfer files from SFTP to Snowflake internal stage
    Returns JSON with transfer statistics
    """
    results = {
        'success': [],
        'failed': [],
        'total_files': 0,
        'total_size_mb': 0,
        'errors': [],
        'transfer_date': datetime.now().isoformat()
    }
    
    try:
        # Get SFTP credentials
        sftp_cred = _snowflake.get_username_password('cred')
        sftp_username = sftp_cred.username
        
        # Setup connection options
        cnopts = pysftp.CnOpts()
        cnopts.hostkeys = None  # Disable host key checking
        
        # Create connection parameters
        conn_params = {
            'host': sftp_server,
            'username': sftp_username,
            'port': port,
            'cnopts': cnopts
        }
        
        # Add authentication method
        if use_private_key:
            sftp_privatekey = sftp_cred.password
            privkeyfile = '/tmp/privkey_' + str(os.getpid())
            with open(privkeyfile, "w") as file:
                file.write(sftp_privatekey)
            conn_params['private_key'] = privkeyfile
        else:
            conn_params['password'] = sftp_cred.password
        
        # Create date-based directory structure
        today = datetime.now().strftime("%Y/%m/%d")
        if stage_directory:
            full_stage_path = f'{stage_name}/{stage_directory}/{today}'
        else:
            full_stage_path = f'{stage_name}/{today}'
        
        # Connect to SFTP and transfer files
        with pysftp.Connection(**conn_params) as sftp:
            if not sftp.exists(remote_path):
                results['errors'].append(f"Remote path does not exist: {remote_path}")
                return json.dumps(results)
            
            sftp.chdir(remote_path)
            all_files = sftp.listdir()
            
            # Filter files by pattern
            matching_files = [f for f in all_files if re.search(pattern, f)]
            results['total_files'] = len(matching_files)
            
            if not matching_files:
                results['errors'].append(f"No files matching pattern: {pattern}")
                return json.dumps(results)
            
            for filename in matching_files:
                try:
                    # Get file info
                    file_stat = sftp.stat(filename)
                    file_size_mb = file_stat.st_size / (1024 * 1024)
                    
                    # Download to temp location
                    local_temp_path = f'/tmp/{filename}'
                    sftp.get(filename, local_temp_path)
                    
                    # Upload to Snowflake stage
                    put_result = session.file.put(
                        local_temp_path,
                        full_stage_path,
                        auto_compress=False,
                        overwrite=True
                    )
                    
                    # Clean up temp file
                    if os.path.exists(local_temp_path):
                        os.remove(local_temp_path)
                    
                    results['success'].append({
                        'filename': filename,
                        'size_mb': round(file_size_mb, 2),
                        'stage_path': full_stage_path
                    })
                    results['total_size_mb'] += file_size_mb
                    
                except Exception as file_error:
                    results['failed'].append({
                        'filename': filename,
                        'error': str(file_error)
                    })
            
            # Cleanup private key file if used
            if use_private_key and os.path.exists(privkeyfile):
                os.remove(privkeyfile)
                
    except Exception as e:
        results['errors'].append(f"Connection error: {str(e)}")
    
    results['total_size_mb'] = round(results['total_size_mb'], 2)
    results['success_count'] = len(results['success'])
    results['failed_count'] = len(results['failed'])
    
    return json.dumps(results, indent=2)
$$;

-- Test the procedure
CALL load_files_from_sftp(
    '@raw_files_stage',
    'daily_files',
    '/upload/folder',           -- Your SFTP remote path
    '.*\.txt$',                  -- Pattern to match .txt files
    'your.sftp.server.com',      -- Your SFTP server
    22,                          -- SFTP port
    TRUE                         -- TRUE for private key, FALSE for password
);
```

### Step 5: Create Target Tables

```sql
-- Example table structure - customize based on your data
CREATE OR REPLACE TABLE customer_data (
    customer_id VARCHAR(50),
    customer_name VARCHAR(200),
    email VARCHAR(100),
    phone VARCHAR(50),
    address VARCHAR(500),
    city VARCHAR(100),
    state VARCHAR(50),
    zip_code VARCHAR(20),
    created_date DATE,
    updated_date DATE,
    -- Metadata columns
    file_name VARCHAR(200),
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (customer_id)
);

-- Create stream for CDC
CREATE OR REPLACE STREAM customer_data_stream
    ON TABLE customer_data
    APPEND_ONLY = TRUE
    COMMENT = 'Stream to track changes in customer_data';

-- Create table for product data
CREATE OR REPLACE TABLE product_data (
    product_id VARCHAR(50),
    product_name VARCHAR(200),
    category VARCHAR(100),
    price DECIMAL(10,2),
    stock_quantity INTEGER,
    supplier_id VARCHAR(50),
    created_date DATE,
    -- Metadata columns
    file_name VARCHAR(200),
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (product_id)
);

CREATE OR REPLACE STREAM product_data_stream
    ON TABLE product_data
    APPEND_ONLY = TRUE;

-- Create table for order data
CREATE OR REPLACE TABLE order_data (
    order_id VARCHAR(50),
    customer_id VARCHAR(50),
    order_date DATE,
    total_amount DECIMAL(10,2),
    status VARCHAR(50),
    shipping_address VARCHAR(500),
    -- Metadata columns
    file_name VARCHAR(200),
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (order_id)
);

CREATE OR REPLACE STREAM order_data_stream
    ON TABLE order_data
    APPEND_ONLY = TRUE;

-- Repeat for all 50+ file types...
-- Use SHOW TABLES to verify
SHOW TABLES;
```

### Step 6: Create Logging Tables

```sql
-- Table to log SFTP transfer results
CREATE OR REPLACE TABLE sftp_load_log (
    log_id NUMBER AUTOINCREMENT,
    load_date TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    transfer_results VARIANT,
    task_name VARCHAR(200),
    status VARCHAR(50),
    PRIMARY KEY (log_id)
);

-- Table to log COPY INTO results
CREATE OR REPLACE TABLE copy_history (
    log_id NUMBER AUTOINCREMENT,
    table_name VARCHAR(100),
    load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    file VARCHAR(500),
    status VARCHAR(50),
    rows_parsed NUMBER,
    rows_loaded NUMBER,
    error_limit NUMBER,
    errors_seen NUMBER,
    first_error VARCHAR(5000),
    first_error_line NUMBER,
    first_error_character NUMBER,
    first_error_column_name VARCHAR(500),
    PRIMARY KEY (log_id)
);

-- Table to track overall pipeline health
CREATE OR REPLACE TABLE pipeline_health (
    check_id NUMBER AUTOINCREMENT,
    check_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    component VARCHAR(100),
    status VARCHAR(50),
    message VARCHAR(5000),
    PRIMARY KEY (check_id)
);
```

### Step 7: Create Task DAG

#### Task 1: Load Files from SFTP

```sql
-- Main task: Load files from SFTP to internal stage
CREATE OR REPLACE TASK daily_sftp_load_task
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = 'USING CRON 0 2 * * * America/New_York'  -- Daily at 2 AM EST
    COMMENT = 'Daily task to load files from SFTP to Snowflake stage'
AS
DECLARE
    transfer_result VARIANT;
    result_status VARCHAR;
BEGIN
    -- Transfer files from SFTP
    transfer_result := (
        CALL load_files_from_sftp(
            '@raw_files_stage',
            'daily_files',
            '/upload/folder',           -- Your SFTP remote path
            '.*\.txt$',                  -- Pattern for .txt files
            'your.sftp.server.com',      -- Your SFTP server
            22,                          -- SFTP port
            TRUE                         -- TRUE for private key
        )
    );
    
    -- Determine status
    result_status := CASE 
        WHEN transfer_result:success_count::INT > 0 THEN 'SUCCESS'
        WHEN transfer_result:failed_count::INT > 0 THEN 'PARTIAL_SUCCESS'
        ELSE 'FAILED'
    END;
    
    -- Log the results
    INSERT INTO sftp_load_log (load_date, transfer_results, task_name, status)
    VALUES (CURRENT_TIMESTAMP(), transfer_result, 'daily_sftp_load_task', result_status);
    
    -- Log to pipeline health
    INSERT INTO pipeline_health (component, status, message)
    VALUES (
        'SFTP_TRANSFER',
        result_status,
        'Transferred ' || transfer_result:success_count::VARCHAR || ' files, ' ||
        'Failed: ' || transfer_result:failed_count::VARCHAR
    );
    
    RETURN 'SFTP transfer completed: ' || result_status;
END;
```

#### Task 2: Load Customer Data

```sql
CREATE OR REPLACE TASK load_customer_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load customer data from stage to table'
AS
BEGIN
    -- Copy data from stage to table
    COPY INTO customer_data (
        customer_id,
        customer_name,
        email,
        phone,
        address,
        city,
        state,
        zip_code,
        created_date,
        updated_date,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::VARCHAR,
            $4::VARCHAR,
            $5::VARCHAR,
            $6::VARCHAR,
            $7::VARCHAR,
            $8::VARCHAR,
            $9::DATE,
            $10::DATE,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*customer.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;  -- Only load new files
    
    -- Log the copy results
    INSERT INTO copy_history (
        table_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, error_limit, errors_seen,
        first_error, first_error_line, first_error_character,
        first_error_column_name
    )
    SELECT 
        'customer_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "error_limit",
        "errors_seen",
        "first_error",
        "first_error_line",
        "first_error_character",
        "first_error_column_name"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    
    -- Log to pipeline health
    INSERT INTO pipeline_health (component, status, message)
    SELECT 
        'CUSTOMER_DATA_LOAD',
        CASE WHEN SUM("errors_seen") = 0 THEN 'SUCCESS' ELSE 'PARTIAL_SUCCESS' END,
        'Loaded ' || SUM("rows_loaded")::VARCHAR || ' rows from ' || 
        COUNT(DISTINCT "file")::VARCHAR || ' files'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID(-1)));
END;
```

#### Task 3: Load Product Data

```sql
CREATE OR REPLACE TASK load_product_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load product data from stage to table'
AS
BEGIN
    COPY INTO product_data (
        product_id,
        product_name,
        category,
        price,
        stock_quantity,
        supplier_id,
        created_date,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::VARCHAR,
            $4::DECIMAL(10,2),
            $5::INTEGER,
            $6::VARCHAR,
            $7::DATE,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*product.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'order_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;

-- Repeat similar tasks for remaining 47+ file types...
```

#### Task 5: Cleanup Processed Files

```sql
CREATE OR REPLACE TASK cleanup_processed_files_task
    WAREHOUSE = COMPUTE_WH
    AFTER load_customer_data_task, load_product_data_task, load_order_data_task
    -- Add all load tasks in the AFTER clause
    COMMENT = 'Archive and cleanup processed files from stage'
AS
BEGIN
    -- Remove files older than 7 days from raw stage
    EXECUTE IMMEDIATE $
    DECLARE
        file_count INTEGER DEFAULT 0;
        removed_size_mb FLOAT DEFAULT 0;
    BEGIN
        -- Get count and size of files to be removed
        SELECT 
            COUNT(*),
            SUM(SIZE) / (1024 * 1024)
        INTO file_count, removed_size_mb
        FROM DIRECTORY(@raw_files_stage)
        WHERE LAST_MODIFIED < DATEADD(day, -7, CURRENT_TIMESTAMP());
        
        -- Remove old files
        REMOVE @raw_files_stage 
        PATTERN = '.*'
        WHERE LAST_MODIFIED < DATEADD(day, -7, CURRENT_TIMESTAMP());
        
        -- Log cleanup activity
        INSERT INTO pipeline_health (component, status, message)
        VALUES (
            'FILE_CLEANUP',
            'SUCCESS',
            'Removed ' || file_count::VARCHAR || ' files (' || 
            ROUND(removed_size_mb, 2)::VARCHAR || ' MB)'
        );
    END;
    $;
END;
```

#### Resume Tasks (Start the DAG)

```sql
-- Resume tasks in correct order (child tasks first, parent last)
ALTER TASK cleanup_processed_files_task RESUME;
ALTER TASK load_order_data_task RESUME;
ALTER TASK load_product_data_task RESUME;
ALTER TASK load_customer_data_task RESUME;
-- Resume all other load tasks...
ALTER TASK daily_sftp_load_task RESUME;

-- Verify all tasks are scheduled
SHOW TASKS;

-- Check next scheduled run time
SELECT 
    name,
    state,
    schedule,
    TIMESTAMPDIFF(SECOND, CURRENT_TIMESTAMP, scheduled_time) AS seconds_to_next_run,
    scheduled_time,
    CONVERT_TIMEZONE('America/New_York', scheduled_time) AS scheduled_time_est
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY())
WHERE state = 'SCHEDULED'
ORDER BY scheduled_time;
```

### Step 8: Create Advanced Multi-File Processing Procedure

For processing all 50+ file types dynamically:

```sql
CREATE OR REPLACE PROCEDURE process_all_file_types()
RETURNS VARCHAR
LANGUAGE SQL
COMMENT = 'Process all file types from stage to tables'
AS
$
DECLARE
    tables CURSOR FOR 
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'SFTP_PIPELINE' 
        AND table_name LIKE '%_DATA'
        AND table_name NOT IN ('SFTP_LOAD_LOG', 'COPY_HISTORY', 'PIPELINE_HEALTH');
    
    table_name VARCHAR;
    file_pattern VARCHAR;
    rows_loaded INTEGER;
    total_rows INTEGER DEFAULT 0;
    processed_count INTEGER DEFAULT 0;
BEGIN
    -- Loop through all data tables
    FOR record IN tables DO
        table_name := record.table_name;
        
        -- Derive file pattern from table name
        -- Example: customer_data -> .*customer.*\.txt$
        file_pattern := '.*' || REPLACE(LOWER(table_name), '_data', '') || '.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table;
        
        BEGIN
            -- Dynamic COPY INTO
            EXECUTE IMMEDIATE 
                'COPY INTO ' || table_name ||
                ' FROM @raw_files_stage/daily_files/ ' ||
                'PATTERN = ''' || file_pattern || ''' ' ||
                'FILE_FORMAT = double_pipe_format ' ||
                'ON_ERROR = ''CONTINUE'' ' ||
                'FORCE = FALSE';
            
            -- Get row count from last query
            SELECT SUM("rows_loaded")
            INTO rows_loaded
            FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            
            total_rows := total_rows + COALESCE(rows_loaded, 0);
            processed_count := processed_count + 1;
            
            -- Log success
            INSERT INTO copy_history (table_name, load_timestamp, status, rows_loaded)
            SELECT 
                :table_name,
                CURRENT_TIMESTAMP(),
                'SUCCESS',
                SUM("rows_loaded")
            FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            
        EXCEPTION
            WHEN OTHER THEN
                -- Log error
                INSERT INTO pipeline_health (component, status, message)
                VALUES (
                    'COPY_INTO_' || table_name,
                    'FAILED',
                    'Error: ' || SQLERRM
                );
        END;
    END FOR;
    
    RETURN 'Processed ' || processed_count || ' tables, loaded ' || total_rows || ' total rows';
END;
$;

-- Create task to use this procedure
CREATE OR REPLACE TASK process_all_files_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
AS
    CALL process_all_file_types();
```

---

## Storage Locations

### Internal Stage Structure

```
@raw_files_stage/
├── daily_files/
│   ├── 2025/
│   │   ├── 10/
│   │   │   ├── 01/
│   │   │   │   ├── customer_20251001.txt
│   │   │   │   ├── product_20251001.txt
│   │   │   │   ├── order_20251001.txt
│   │   │   │   └── ... (50+ files)
│   │   │   ├── 02/
│   │   │   │   └── ... (next day's files)
│   │   │   └── 03/
│   │   └── 11/
│   └── 2026/
└── test_run/
    └── (test files)
```

### Viewing Stage Contents

```sql
-- List all files in stage
LIST @raw_files_stage;

-- List files with details
SELECT 
    RELATIVE_PATH,
    SIZE,
    ROUND(SIZE / (1024 * 1024), 2) AS size_mb,
    LAST_MODIFIED,
    MD5
FROM DIRECTORY(@raw_files_stage)
ORDER BY LAST_MODIFIED DESC;

-- Get stage statistics
SELECT 
    COUNT(*) AS total_files,
    ROUND(SUM(SIZE) / (1024 * 1024), 2) AS total_size_mb,
    MIN(LAST_MODIFIED) AS oldest_file,
    MAX(LAST_MODIFIED) AS newest_file
FROM DIRECTORY(@raw_files_stage);

-- Find files by date
SELECT 
    RELATIVE_PATH,
    SIZE,
    LAST_MODIFIED
FROM DIRECTORY(@raw_files_stage)
WHERE RELATIVE_PATH LIKE '%2025/10/01%';
```

### Storage Cost Estimation

```sql
-- Calculate monthly storage cost
-- Assuming $23/TB/month for cloud storage
SELECT 
    ROUND(SUM(SIZE) / (1024 * 1024 * 1024 * 1024), 4) AS size_tb,
    ROUND(SUM(SIZE) / (1024 * 1024 * 1024 * 1024) * 23, 2) AS monthly_cost_usd
FROM DIRECTORY(@raw_files_stage);
```

---

## Monitoring & Troubleshooting

### Monitor Task Execution

```sql
-- View recent task runs
SELECT 
    NAME,
    STATE,
    SCHEDULED_TIME,
    QUERY_START_TIME,
    COMPLETED_TIME,
    TIMESTAMPDIFF(SECOND, QUERY_START_TIME, COMPLETED_TIME) AS duration_seconds,
    ERROR_CODE,
    ERROR_MESSAGE,
    QUERY_TEXT
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP()),
    RESULT_LIMIT => 100
))
ORDER BY SCHEDULED_TIME DESC;

-- Check for failed tasks
SELECT 
    NAME,
    SCHEDULED_TIME,
    ERROR_MESSAGE,
    QUERY_TEXT
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -1, CURRENT_TIMESTAMP())
))
WHERE STATE = 'FAILED'
ORDER BY SCHEDULED_TIME DESC;

-- Get task execution summary
SELECT 
    NAME,
    STATE,
    COUNT(*) AS execution_count,
    AVG(TIMESTAMPDIFF(SECOND, QUERY_START_TIME, COMPLETED_TIME)) AS avg_duration_sec,
    MAX(TIMESTAMPDIFF(SECOND, QUERY_START_TIME, COMPLETED_TIME)) AS max_duration_sec
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -30, CURRENT_TIMESTAMP())
))
GROUP BY NAME, STATE
ORDER BY NAME, STATE;
```

### Monitor SFTP Transfers

```sql
-- View SFTP transfer history
SELECT 
    log_id,
    load_date,
    task_name,
    status,
    transfer_results:total_files::INT AS total_files,
    transfer_results:success_count::INT AS successful_files,
    transfer_results:failed_count::INT AS failed_files,
    transfer_results:total_size_mb::FLOAT AS total_size_mb,
    transfer_results:errors AS errors
FROM sftp_load_log
ORDER BY load_date DESC
LIMIT 30;

-- Check for transfer failures
SELECT 
    log_id,
    load_date,
    status,
    transfer_results:failed AS failed_files,
    transfer_results:errors AS errors
FROM sftp_load_log
WHERE status != 'SUCCESS'
OR transfer_results:failed_count::INT > 0
ORDER BY load_date DESC;

-- Get transfer statistics
SELECT 
    DATE(load_date) AS transfer_date,
    COUNT(*) AS transfer_attempts,
    SUM(transfer_results:success_count::INT) AS total_files_transferred,
    ROUND(SUM(transfer_results:total_size_mb::FLOAT), 2) AS total_mb_transferred,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_transfers
FROM sftp_load_log
WHERE load_date >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY DATE(load_date)
ORDER BY transfer_date DESC;
```

### Monitor COPY INTO Operations

```sql
-- View recent COPY INTO results
SELECT 
    table_name,
    load_timestamp,
    file,
    status,
    rows_parsed,
    rows_loaded,
    errors_seen,
    first_error
FROM copy_history
WHERE load_timestamp >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY load_timestamp DESC
LIMIT 100;

-- Check for load errors
SELECT 
    table_name,
    load_timestamp,
    file,
    errors_seen,
    first_error,
    first_error_line,
    first_error_column_name
FROM copy_history
WHERE errors_seen > 0
ORDER BY load_timestamp DESC;

-- Get load statistics by table
SELECT 
    table_name,
    DATE(load_timestamp) AS load_date,
    COUNT(DISTINCT file) AS files_processed,
    SUM(rows_loaded) AS total_rows_loaded,
    SUM(errors_seen) AS total_errors
FROM copy_history
WHERE load_timestamp >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY table_name, DATE(load_timestamp)
ORDER BY table_name, load_date DESC;
```

### Monitor Pipeline Health

```sql
-- View overall pipeline health
SELECT 
    component,
    status,
    check_timestamp,
    message
FROM pipeline_health
WHERE check_timestamp >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY check_timestamp DESC;

-- Check for failures
SELECT 
    component,
    COUNT(*) AS failure_count,
    MAX(check_timestamp) AS last_failure,
    LISTAGG(DISTINCT message, '; ') AS error_messages
FROM pipeline_health
WHERE status IN ('FAILED', 'PARTIAL_SUCCESS')
AND check_timestamp >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY component
ORDER BY failure_count DESC;

-- Daily health summary
SELECT 
    DATE(check_timestamp) AS check_date,
    component,
    status,
    COUNT(*) AS occurrence_count
FROM pipeline_health
WHERE check_timestamp >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY DATE(check_timestamp), component, status
ORDER BY check_date DESC, component;
```

### Create Monitoring Dashboard View

```sql
CREATE OR REPLACE VIEW pipeline_dashboard AS
SELECT 
    'SFTP Transfers' AS metric_category,
    DATE(load_date) AS metric_date,
    SUM(transfer_results:success_count::INT) AS success_count,
    SUM(transfer_results:failed_count::INT) AS failure_count,
    ROUND(SUM(transfer_results:total_size_mb::FLOAT), 2) AS total_mb
FROM sftp_load_log
WHERE load_date >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY DATE(load_date)

UNION ALL

SELECT 
    'Data Loads' AS metric_category,
    DATE(load_timestamp) AS metric_date,
    SUM(rows_loaded) AS success_count,
    SUM(errors_seen) AS failure_count,
    COUNT(DISTINCT file) AS total_mb
FROM copy_history
WHERE load_timestamp >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY DATE(load_timestamp)

ORDER BY metric_category, metric_date DESC;

-- Query the dashboard
SELECT * FROM pipeline_dashboard;
```

### Troubleshooting Common Issues

#### Issue 1: SFTP Connection Failures

```sql
-- Check network rule and integration
SHOW INTEGRATIONS LIKE 'sftp_external_access';
SHOW NETWORK RULES LIKE 'sftp_network_rule';

-- Test SFTP connection
CALL load_files_from_sftp(
    '@raw_files_stage',
    'test',
    '/',
    '.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table,
    'your.sftp.server.com',
    22,
    TRUE
);

-- Check error details
SELECT 
    transfer_results:errors AS connection_errors
FROM sftp_load_log
WHERE status = 'FAILED'
ORDER BY load_date DESC
LIMIT 1;
```

#### Issue 2: Files Not Loading

```sql
-- Verify files are in stage
LIST @raw_files_stage/daily_files/;

-- Check file format
SELECT 
    $1, $2, $3, $4, $5
FROM @raw_files_stage/daily_files/
LIMIT 10;

-- Validate with VALIDATION_MODE
COPY INTO customer_data
FROM @raw_files_stage/daily_files/
PATTERN = '.*customer.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table
FILE_FORMAT = double_pipe_format
VALIDATION_MODE = 'RETURN_ERRORS';

-- Check for column count mismatches
COPY INTO customer_data
FROM @raw_files_stage/daily_files/
PATTERN = '.*customer.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table
FILE_FORMAT = double_pipe_format
VALIDATION_MODE = 'RETURN_ALL_ERRORS';
```

#### Issue 3: Task Not Running

```sql
-- Check if task is suspended
SHOW TASKS LIKE 'daily_sftp_load_task';

-- Resume if needed
ALTER TASK daily_sftp_load_task RESUME;

-- Check task dependencies
SELECT 
    NAME,
    STATE,
    PREDECESSORS,
    SCHEDULE
FROM TABLE(INFORMATION_SCHEMA.TASK_DEPENDENTS(
    TASK_NAME => 'DATA_INGESTION.SFTP_PIPELINE.DAILY_SFTP_LOAD_TASK'
));

-- Force execute for testing
EXECUTE TASK daily_sftp_load_task;
```

---

## Performance Optimization

### 1. Warehouse Sizing

```sql
-- For GB-sized files, use larger warehouses
ALTER TASK daily_sftp_load_task 
    SET WAREHOUSE = LARGE_WH;

-- For parallel processing
CREATE WAREHOUSE IF NOT EXISTS XLARGE_WH
    WAREHOUSE_SIZE = 'X-LARGE'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

ALTER TASK daily_sftp_load_task 
    SET WAREHOUSE = XLARGE_WH;
```

### 2. Parallel File Processing

```sql
-- Create multiple load tasks for parallel processing
-- Group 1: Customer & Product files
CREATE TASK load_group_1_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
AS
BEGIN
    CALL load_files_from_sftp('@raw_files_stage', 'group1', '/path', '.*customer|product.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table, 'server', 22, TRUE);
END;

-- Group 2: Order & Inventory files
CREATE TASK load_group_2_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
AS
BEGIN
    CALL load_files_from_sftp('@raw_files_stage', 'group2', '/path', '.*order|inventory.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table, 'server', 22, TRUE);
END;

-- Groups 3-10 for remaining files...
```

### 3. Table Clustering

```sql
-- Add clustering for better query performance
ALTER TABLE customer_data 
    CLUSTER BY (created_date, customer_id);

ALTER TABLE product_data 
    CLUSTER BY (category, product_id);

ALTER TABLE order_data 
    CLUSTER BY (order_date, customer_id);

-- Monitor clustering
SELECT 
    TABLE_NAME,
    CLUSTERING_KEY,
    TOTAL_PARTITION_COUNT,
    AVERAGE_DEPTH,
    AVERAGE_OVERLAPS
FROM TABLE(INFORMATION_SCHEMA.AUTOMATIC_CLUSTERING_HISTORY(
    DATE_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP())
));
```

### 4. Optimize COPY INTO Performance

```sql
-- Use larger file sizes (100-250MB compressed) for better parallelization
-- Split large files on SFTP side if possible

-- Use COPY optimization options
COPY INTO customer_data
FROM @raw_files_stage/daily_files/
PATTERN = '.*customer.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table
FILE_FORMAT = double_pipe_format
ON_ERROR = 'CONTINUE'
SIZE_LIMIT = 1000000000  -- 1GB per batch
PURGE = FALSE;

-- Monitor COPY performance
SELECT 
    TABLE_NAME,
    FILE_NAME,
    FILE_SIZE,
    ROW_COUNT,
    ROW_PARSED,
    FIRST_ERROR_MESSAGE,
    FIRST_ERROR_LINE_NUMBER,
    FIRST_ERROR_CHARACTER_POS,
    FIRST_ERROR_COLUMN_NAME,
    ERROR_COUNT,
    ERROR_LIMIT,
    STATUS,
    LOAD_TIME
FROM TABLE(INFORMATION_SCHEMA.LOAD_HISTORY(
    TABLE_NAME => 'CUSTOMER_DATA',
    START_TIME => DATEADD('day', -7, CURRENT_TIMESTAMP())
))
ORDER BY LAST_LOAD_TIME DESC;
```

### 5. File Compression

```sql
-- Enable auto-compression in file format
ALTER FILE FORMAT double_pipe_format
    SET COMPRESSION = 'AUTO';

-- For putting files, use auto-compress
-- (Already enabled in Python procedure)
session.file.put(
    local_temp_path,
    full_stage_path,
    auto_compress=True,  -- ← Compress before upload
    overwrite=True
);
```

### 6. Incremental Processing

```sql
-- Only process new files using FORCE=FALSE
COPY INTO customer_data
FROM @raw_files_stage/daily_files/
PATTERN = '.*customer.*\.txt_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table
FILE_FORMAT = double_pipe_format
FORCE = FALSE;  -- ← Skip already loaded files

-- Track loaded files
CREATE TABLE IF NOT EXISTS loaded_files_tracker (
    file_name VARCHAR(500),
    table_name VARCHAR(100),
    load_timestamp TIMESTAMP_NTZ,
    row_count NUMBER,
    PRIMARY KEY (file_name, table_name)
);
```

---

## Complete Code Repository

### Quick Start Script

```sql
-- =============================================================================
-- SNOWFLAKE SFTP INGESTION: QUICK START
-- =============================================================================
-- Execute this script to set up the complete pipeline
-- Customize the following variables before running:
--   - SFTP server details
--   - Credentials
--   - File patterns
--   - Table schemas
-- =============================================================================

-- STEP 1: Setup
USE ROLE SYSADMIN;
CREATE DATABASE IF NOT EXISTS data_ingestion;
CREATE SCHEMA IF NOT EXISTS data_ingestion.sftp_pipeline;
USE SCHEMA data_ingestion.sftp_pipeline;
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH WITH WAREHOUSE_SIZE = 'MEDIUM';
USE WAREHOUSE COMPUTE_WH;

-- STEP 2: Create secret (CUSTOMIZE THIS)
CREATE OR REPLACE SECRET sftp_credentials
    TYPE = password
    USERNAME = 'YOUR_USERNAME'
    PASSWORD = 'YOUR_PASSWORD_OR_PRIVATE_KEY';

-- STEP 3: Create network access
CREATE OR REPLACE NETWORK RULE sftp_network_rule
    TYPE = HOST_PORT
    VALUE_LIST = ('your.sftp.server.com:22')
    MODE = EGRESS;

CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION sftp_external_access
    ALLOWED_NETWORK_RULES = (sftp_network_rule)
    ALLOWED_AUTHENTICATION_SECRETS = (sftp_credentials)
    ENABLED = true;

-- STEP 4: Create file format and stages
CREATE OR REPLACE FILE FORMAT double_pipe_format
    TYPE = 'CSV'
    FIELD_DELIMITER = '||'
    SKIP_HEADER = 1;

CREATE OR REPLACE STAGE raw_files_stage
    FILE_FORMAT = double_pipe_format
    DIRECTORY = (ENABLE = TRUE);

-- STEP 5: Create Python procedure (copy from Step 4 above)
-- [Include full load_files_from_sftp procedure]

-- STEP 6: Create tables (customize based on your schemas)
-- [Include your table definitions]

-- STEP 7: Create logging tables
-- [Include sftp_load_log, copy_history, pipeline_health]

-- STEP 8: Create tasks
-- [Include all task definitions]

-- STEP 9: Resume tasks
-- [Include task resume commands]

-- STEP 10: Test
EXECUTE TASK daily_sftp_load_task;
```

### Maintenance Scripts

```sql
-- =============================================================================
-- MAINTENANCE SCRIPT: Run weekly or as needed
-- =============================================================================

-- Suspend all tasks for maintenance
ALTER TASK daily_sftp_load_task SUSPEND;
ALTER TASK load_customer_data_task SUSPEND;
-- Suspend all other tasks...

-- Clean up old logs (keep 90 days)
DELETE FROM sftp_load_log 
WHERE load_date < DATEADD('day', -90, CURRENT_TIMESTAMP());

DELETE FROM copy_history 
WHERE load_timestamp < DATEADD('day', -90, CURRENT_TIMESTAMP());

DELETE FROM pipeline_health 
WHERE check_timestamp < DATEADD('day', -90, CURRENT_TIMESTAMP());

-- Vacuum tables to reclaim space
ALTER TABLE customer_data RECLUSTER;
ALTER TABLE product_data RECLUSTER;
-- Repeat for all tables...

-- Resume tasks
ALTER TASK load_customer_data_task RESUME;
ALTER TASK daily_sftp_load_task RESUME;
-- Resume all other tasks...
```

### Emergency Rollback Script

```sql
-- =============================================================================
-- EMERGENCY ROLLBACK SCRIPT
-- =============================================================================
-- Use this if you need to quickly disable the pipeline

-- Suspend all tasks immediately
EXECUTE IMMEDIATE $
DECLARE
    task_cursor CURSOR FOR 
        SELECT name FROM information_schema.tasks 
        WHERE task_schema = 'SFTP_PIPELINE';
BEGIN
    FOR task_rec IN task_cursor DO
        EXECUTE IMMEDIATE 'ALTER TASK ' || task_rec.name || ' SUSPEND';
    END FOR;
END;
$;

-- Verify all tasks are suspended
SELECT name, state 
FROM information_schema.tasks 
WHERE task_schema = 'SFTP_PIPELINE';
```

---

## Appendix

### A. File Format Options

```sql
-- Double-pipe with header
CREATE FILE FORMAT double_pipe_format
    TYPE = 'CSV'
    FIELD_DELIMITER = '||'
    SKIP_HEADER = 1;

-- Double-pipe without header
CREATE FILE FORMAT double_pipe_no_header
    TYPE = 'CSV'
    FIELD_DELIMITER = '||'
    SKIP_HEADER = 0;

-- Double-pipe with quotes
CREATE FILE FORMAT double_pipe_quoted
    TYPE = 'CSV'
    FIELD_DELIMITER = '||'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1;

-- Double-pipe with escape characters
CREATE FILE FORMAT double_pipe_escaped
    TYPE = 'CSV'
    FIELD_DELIMITER = '||'
    ESCAPE = '\\'
    SKIP_HEADER = 1;
```

### B. Alternative Authentication Methods

```sql
-- Using OAuth (if supported by SFTP server)
CREATE SECRET sftp_oauth_secret
    TYPE = OAUTH2
    OAUTH_REFRESH_TOKEN = 'your_refresh_token'
    API_AUTHENTICATION = oauth_integration_name;

-- Using generic HTTP basic auth (for SFTP over HTTPS)
CREATE SECRET sftp_basic_auth
    TYPE = password
    USERNAME = 'api_username'
    PASSWORD = 'api_key';
```

### C. Notification Setup

```sql
-- Create email notification for failures
CREATE NOTIFICATION INTEGRATION email_notification
    TYPE = EMAIL
    ENABLED = TRUE
    ALLOWED_RECIPIENTS = ('data-team@company.com');

-- Add error notification to task
CREATE OR REPLACE TASK daily_sftp_load_task
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = 'USING CRON 0 2 * * * America/New_York'
    ERROR_INTEGRATION = email_notification
AS
-- [task definition]
```

### D. Cost Optimization Tips

1. **Auto-suspend warehouses**: Set to 60-300 seconds
2. **Right-size warehouses**: Start with MEDIUM, scale as needed
3. **Use FORCE=FALSE**: Avoid reloading same files
4. **Compress files**: Enable auto-compression
5. **Clean up stages**: Remove files after retention period
6. **Monitor credits**: Set up cost alerts in Snowflake

```sql
-- Monitor credit usage
SELECT 
    DATE(START_TIME) AS usage_date,
    WAREHOUSE_NAME,
    SUM(CREDITS_USED) AS total_credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE START_TIME >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY DATE(START_TIME), WAREHOUSE_NAME
ORDER BY usage_date DESC, total_credits DESC;
```

---

## Support & Additional Resources

### Snowflake Documentation
- External Network Access: https://docs.snowflake.com/en/developer-guide/external-network-access/
- Tasks: https://docs.snowflake.com/en/user-guide/tasks-intro
- COPY INTO: https://docs.snowflake.com/en/sql-reference/sql/copy-into-table

### Community Resources
- Snowflake Community: https://community.snowflake.com/
- Stack Overflow: Tag `snowflake-cloud-data-platform`

### Author Contact
For questions about this implementation, please refer to your internal data engineering team or Snowflake support.

---

**Document Version**: 1.0  
**Last Updated**: October 1, 2025  
**License**: Internal Use Only

---

## End of Guide_name, load_timestamp, file, status, 
        rows_parsed, rows_loaded, errors_seen
    )
    SELECT 
        'product_data',
        CURRENT_TIMESTAMP(),
        "file",
        "status",
        "rows_parsed",
        "rows_loaded",
        "errors_seen"
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
END;
```

#### Task 4: Load Order Data

```sql
CREATE OR REPLACE TASK load_order_data_task
    WAREHOUSE = COMPUTE_WH
    AFTER daily_sftp_load_task
    COMMENT = 'Load order data from stage to table'
AS
BEGIN
    COPY INTO order_data (
        order_id,
        customer_id,
        order_date,
        total_amount,
        status,
        shipping_address,
        file_name
    )
    FROM (
        SELECT 
            $1::VARCHAR,
            $2::VARCHAR,
            $3::DATE,
            $4::DECIMAL(10,2),
            $5::VARCHAR,
            $6::VARCHAR,
            METADATA$FILENAME
        FROM @raw_files_stage/daily_files/
    )
    PATTERN = '.*order.*\.txt$'
    FILE_FORMAT = double_pipe_format
    ON_ERROR = 'CONTINUE'
    FORCE = FALSE;
    
    -- Log results
    INSERT INTO copy_history (
        table
