"""
Sales Data Ingestion Pipeline
=============================
A simple pipeline to ingest CSV sales data, clean it, and load into SQLite database.
"""

import pandas as pd
import sqlite3
import logging
import os
from datetime import datetime, date
from pathlib import Path
import argparse

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class SalesDataPipeline:
    def __init__(self, db_path='sales_data.db', data_dir='data'):
        self.db_path = db_path
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(exist_ok=True)
        self.setup_database()
    
    def setup_database(self):
        """Create database tables if they don't exist"""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS sales (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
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
                )
            ''')
            
            conn.execute('''
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT NOT NULL,
                    run_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    records_processed INTEGER,
                    records_valid INTEGER,
                    records_invalid INTEGER,
                    status TEXT
                )
            ''')
            logger.info("Database tables created/verified")
    
    def validate_data(self, df):
        """Clean and validate the sales data"""
        logger.info(f"Starting validation for {len(df)} records")
        
        clean_df = df.copy()
        validation_issues = []
        
        try:
            clean_df['date'] = pd.to_datetime(clean_df['date']).dt.date
        except Exception as e:
            validation_issues.append(f"Date conversion error: {e}")
        
        numeric_columns = ['quantity', 'unit_price']
        for col in numeric_columns:
            if col in clean_df.columns:
                clean_df[col] = pd.to_numeric(clean_df[col], errors='coerce')
        
        if 'total_amount' not in clean_df.columns:
            clean_df['total_amount'] = clean_df['quantity'] * clean_df['unit_price']
        
        initial_count = len(clean_df)
        
        clean_df = clean_df.dropna(subset=['date', 'product_id', 'quantity', 'unit_price'])
        
        clean_df = clean_df[
            (clean_df['quantity'] > 0) & 
            (clean_df['unit_price'] > 0) &
            (clean_df['total_amount'] > 0)
        ]
        
        text_columns = ['product_name', 'category', 'customer_id', 'sales_rep', 'region']
        for col in text_columns:
            if col in clean_df.columns:
                clean_df[col] = clean_df[col].astype(str).str.strip()
                clean_df[col] = clean_df[col].replace('nan', '')
        
        valid_count = len(clean_df)
        invalid_count = initial_count - valid_count
        
        logger.info(f"Validation complete: {valid_count} valid, {invalid_count} invalid records")
        
        return clean_df, valid_count, invalid_count
    
    def load_data(self, df, filename):
        """Load cleaned data into SQLite database"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                df.to_sql('sales', conn, if_exists='append', index=False)
                
                # Log pipeline run
                conn.execute('''
                    INSERT INTO pipeline_runs 
                    (filename, records_processed, records_valid, records_invalid, status)
                    VALUES (?, ?, ?, ?, ?)
                ''', (filename, len(df), len(df), 0, 'SUCCESS'))
                
            logger.info(f"Successfully loaded {len(df)} records to database")
            return True
        except Exception as e:
            logger.error(f"Database loading error: {e}")
            return False
    
    def process_file(self, file_path):
        """Process a single CSV file"""
        logger.info(f"Processing file: {file_path}")
        
        try:
            df = pd.read_csv(file_path)
            logger.info(f"Read {len(df)} records from {file_path}")
            
            clean_df, valid_count, invalid_count = self.validate_data(df)
            
            if len(clean_df) == 0:
                logger.warning(f"No valid records found in {file_path}")
                return False
            
            success = self.load_data(clean_df, os.path.basename(file_path))
            
            if success:
                logger.info(f"Pipeline completed successfully for {file_path}")
                return True
            else:
                logger.error(f"Pipeline failed for {file_path}")
                return False
                
        except Exception as e:
            logger.error(f"Error processing {file_path}: {e}")
            return False
    
    def process_directory(self, directory=None):
        """Process all CSV files in the data directory"""
        data_dir = Path(directory) if directory else self.data_dir
        csv_files = list(data_dir.glob("*.csv"))
        
        if not csv_files:
            logger.warning(f"No CSV files found in {data_dir}")
            return
        
        logger.info(f"Found {len(csv_files)} CSV files to process")
        
        successful = 0
        for file_path in csv_files:
            if self.process_file(file_path):
                successful += 1
        
        logger.info(f"Processing complete: {successful}/{len(csv_files)} files successful")
    
    def generate_report(self):
        """Generate basic sales reports"""
        with sqlite3.connect(self.db_path) as conn:
            daily_sales = pd.read_sql_query('''
                SELECT 
                    date,
                    COUNT(*) as transactions,
                    SUM(quantity) as total_quantity,
                    SUM(total_amount) as total_revenue,
                    AVG(total_amount) as avg_transaction
                FROM sales 
                GROUP BY date 
                ORDER BY date DESC
                LIMIT 10
            ''', conn)
        
            product_sales = pd.read_sql_query('''
                SELECT 
                    product_name,
                    category,
                    COUNT(*) as transactions,
                    SUM(quantity) as total_quantity,
                    SUM(total_amount) as total_revenue
                FROM sales 
                GROUP BY product_name, category
                ORDER BY total_revenue DESC
                LIMIT 10
            ''', conn)
        
            regional_sales = pd.read_sql_query('''
                SELECT 
                    region,
                    COUNT(*) as transactions,
                    SUM(total_amount) as total_revenue,
                    AVG(total_amount) as avg_transaction
                FROM sales 
                WHERE region != ''
                GROUP BY region
                ORDER BY total_revenue DESC
            ''', conn)
            
        print("\n" + "="*50)
        print("SALES PIPELINE REPORT")
        print("="*50)
        
        print("\nDaily Sales Summary (Last 10 Days):")
        print("-" * 40)
        print(daily_sales.to_string(index=False))
        
        print("\nTop 10 Products by Revenue:")
        print("-" * 40)
        print(product_sales.to_string(index=False))
        
        print("\nRegional Performance:")
        print("-" * 40)
        print(regional_sales.to_string(index=False))
        
        pipeline_history = pd.read_sql_query('''
            SELECT filename, run_date, records_processed, status 
            FROM pipeline_runs 
            ORDER BY run_date DESC 
            LIMIT 5
        ''', conn)
        
        print("\nRecent Pipeline Runs:")
        print("-" * 40)
        print(pipeline_history.to_string(index=False))

def create_sample_data():
    """Create sample CSV files for testing"""
    import random
    from datetime import timedelta
    
    products = [
        ("LAPTOP001", "Gaming Laptop", "Electronics"),
        ("PHONE002", "Smartphone", "Electronics"),
        ("DESK003", "Office Desk", "Furniture"),
        ("CHAIR004", "Ergonomic Chair", "Furniture"),
        ("BOOK005", "Python Programming", "Books"),
    ]
    
    regions = ["North", "South", "East", "West", "Central"]
    sales_reps = ["Alice Johnson", "Bob Smith", "Carol Davis", "David Wilson", "Eva Brown"]
    
    data = []
    base_date = date.today() - timedelta(days=7)
    
    for i in range(7):
        current_date = base_date + timedelta(days=i)
        daily_transactions = random.randint(10, 30)
        
        for _ in range(daily_transactions):
            product_id, product_name, category = random.choice(products)
            quantity = random.randint(1, 5)
            unit_price = round(random.uniform(50, 1000), 2)
            
            data.append({
                'date': current_date.strftime('%Y-%m-%d'),
                'product_id': product_id,
                'product_name': product_name,
                'category': category,
                'quantity': quantity,
                'unit_price': unit_price,
                'total_amount': round(quantity * unit_price, 2),
                'customer_id': f"CUST{random.randint(1000, 9999)}",
                'sales_rep': random.choice(sales_reps),
                'region': random.choice(regions)
            })
    
    df = pd.DataFrame(data)
    filename = f"sales_data_{date.today().strftime('%Y%m%d')}.csv"
    df.to_csv(f"data/{filename}", index=False)
    print(f"Sample data created: data/{filename}")

def main():
    parser = argparse.ArgumentParser(description='Sales Data Pipeline')
    parser.add_argument('--create-sample', action='store_true', help='Create sample data')
    parser.add_argument('--file', type=str, help='Process specific file')
    parser.add_argument('--directory', type=str, help='Process files from directory')
    parser.add_argument('--report', action='store_true', help='Generate sales report')
    
    args = parser.parse_args()
    
    pipeline = SalesDataPipeline()
    
    if args.create_sample:
        create_sample_data()
    elif args.file:
        pipeline.process_file(args.file)
    elif args.directory:
        pipeline.process_directory(args.directory)
    elif args.report:
        pipeline.generate_report()
    else:
        pipeline.process_directory()
        pipeline.generate_report()

if __name__ == "__main__":
    main()