# Sales Data Pipeline

A production-ready data ingestion pipeline that processes daily sales CSV files, validates and cleans the data, stores it in a database, and generates business reports.

## Project Overview

This project demonstrates end-to-end data pipeline development skills including data ingestion, validation, transformation, storage, and reporting. Built for scalability and production use.

## Architecture

```
CSV Files → Data Validation → SQLite Database → Business Reports
     ↓            ↓               ↓              ↓
  Raw Data   Clean & Validate   Structured    Insights
```

## Key Features

- **Data Ingestion**: Automated processing of CSV files
- **Data Quality**: Comprehensive validation and cleaning
- **Error Handling**: Robust error handling with detailed logging
- **Database Design**: Proper schema with referential integrity
- **Reporting**: Automated business intelligence reports
- **Monitoring**: Pipeline execution tracking and metrics

## Quick Start

```bash
# Clone and setup
git clone git@github.com:chitresh99/Sales-data-pipeline.git
cd Sales-data-pipeline
pip install -r requirements.txt

# Generate sample data
python main.py --create-sample

# Run the pipeline
python main.py

# View reports
python main.py --report
```

## Technical Implementation

### Data Validation Rules
- Date format validation (YYYY-MM-DD)
- Required field checks (product_id, quantity, price)
- Business logic validation (positive quantities/prices)
- Data type enforcement and conversion
- Duplicate detection and handling

### Database Schema
```sql
-- Main sales table
CREATE TABLE sales (
    id INTEGER PRIMARY KEY,
    date DATE NOT NULL,
    product_id TEXT NOT NULL,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    total_amount REAL NOT NULL,
    customer_id TEXT,
    sales_rep TEXT,
    region TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Pipeline monitoring table
CREATE TABLE pipeline_runs (
    id INTEGER PRIMARY KEY,
    filename TEXT NOT NULL,
    run_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    records_processed INTEGER,
    records_valid INTEGER,
    records_invalid INTEGER,
    status TEXT
);
```

### Command Line Interface
```bash
python main.py --create-sample    # Generate test data
```

## Business Impact

- **Reliability**: Zero data loss with comprehensive error handling
- **Insights**: Automated daily/weekly business reports
- **Scalability**: Easily extensible for additional data sources

## Skills Demonstrated

**Data Engineering:**
- ETL pipeline development
- Data modeling and schema design
- Data quality assurance
- Pipeline orchestration and monitoring

**Python Development:**
- Object-oriented programming
- Error handling and logging
- CLI development with argparse
- Database operations with SQLite

**Software Engineering:**
- Clean, maintainable code architecture
- Comprehensive documentation
- Production-ready error handling
- Automated testing patterns

## Why This Project?

This project showcases real-world data engineering challenges and solutions:

1. **Scalable Design**: Handles growing data volumes efficiently
2. **Production Ready**: Includes monitoring, logging, and error handling
3. **Business Focus**: Generates actionable insights, not just technical solutions
4. **Best Practices**: Follows industry standards for data pipeline development
5. **Extensible**: Easy to modify for different business requirements
