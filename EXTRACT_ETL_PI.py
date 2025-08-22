import pandas as pd
import numpy as np
import sqlite3
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Any, Union
import requests
from dataclasses import dataclass
import schedule
import time
import sys
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import os
from contextlib import contextmanager

# Try different MySQL connectors
try:
    import mysql.connector
    from mysql.connector import Error
    MYSQL_CONNECTOR_AVAILABLE = True
except ImportError:
    MYSQL_CONNECTOR_AVAILABLE = False

try:
    import pymysql
    PYMYSQL_AVAILABLE = True
except ImportError:
    PYMYSQL_AVAILABLE = False

# Configure logging
def setup_logging(log_level: str = "INFO", log_file: str = "etl_pipeline.log") -> logging.Logger:
    """Setup logging configuration"""
    log_format = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    # Create logs directory if it doesn't exist
    log_path = Path(log_file).parent
    log_path.mkdir(exist_ok=True)
    
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format=log_format,
        handlers=[
            logging.FileHandler(log_file, mode='a'),
            logging.StreamHandler(sys.stdout)
        ]
    )
    return logging.getLogger(__name__)

# Initialize logger
logger = setup_logging()

@dataclass
class ETLConfig:
    """Configuration class for ETL pipeline"""
    # API Configuration
    api_url: str = "http://localhost:8000/people_data"
    api_timeout: int = 30
    max_retries: int = 3
    retry_delay: int = 5
    
    # Fallback data source
    fallback_file: str = "sample_data.json"
    use_fallback: bool = True
    
    # Database Configuration
    db_user: str = "root"
    db_password: str = "helloworld1234"
    db_host: str = "localhost"
    db_name: str = "etl"
    db_port: int = 3306
    table_name: str = "people_data"
    db_connector: str = "auto"  # auto, mysql-connector, pymysql, sqlite
    
    # ETL Configuration
    chunk_size: int = 1000
    backup_enabled: bool = True
    validation_enabled: bool = True
    
    @classmethod
    def from_env(cls) -> 'ETLConfig':
        """Create configuration from environment variables"""
        return cls(
            api_url=os.getenv('ETL_API_URL', cls.api_url),
            api_timeout=int(os.getenv('ETL_API_TIMEOUT', cls.api_timeout)),
            max_retries=int(os.getenv('ETL_MAX_RETRIES', cls.max_retries)),
            db_user=os.getenv('ETL_DB_USER', cls.db_user),
            db_password=os.getenv('ETL_DB_PASSWORD', cls.db_password),
            db_host=os.getenv('ETL_DB_HOST', cls.db_host),
            db_name=os.getenv('ETL_DB_NAME', cls.db_name),
            db_port=int(os.getenv('ETL_DB_PORT', cls.db_port)),
            table_name=os.getenv('ETL_TABLE_NAME', cls.table_name),
            chunk_size=int(os.getenv('ETL_CHUNK_SIZE', cls.chunk_size)),
            fallback_file=os.getenv('ETL_FALLBACK_FILE', cls.fallback_file),
            use_fallback=os.getenv('ETL_USE_FALLBACK', 'true').lower() == 'true',
            db_connector=os.getenv('ETL_DB_CONNECTOR', cls.db_connector),
        )

class ETLPipeline:
    """Main ETL Pipeline class"""
    
    def __init__(self, config: ETLConfig):
        self.config = config
        self.engine = None
        self.db_connector_type = self._determine_db_connector()
        self.stats = {
            'start_time': None,
            'end_time': None,
            'extracted_rows': 0,
            'transformed_rows': 0,
            'loaded_rows': 0,
            'data_source': None,
            'db_connector': self.db_connector_type,
            'errors': []
        }
    
    def _determine_db_connector(self) -> str:
        """Determine which database connector to use"""
        if self.config.db_connector != "auto":
            return self.config.db_connector
        
        # Auto-detection logic
        if PYMYSQL_AVAILABLE:
            logger.info("Using PyMySQL connector (recommended for authentication issues)")
            return "pymysql"
        elif MYSQL_CONNECTOR_AVAILABLE:
            logger.info("Using mysql-connector-python")
            return "mysql-connector"
        else:
            logger.warning("No MySQL connectors available, falling back to SQLite")
            return "sqlite"
    
    def create_sample_data_file(self):
        """Create a sample data file for fallback"""
        sample_data = [
            {
                'ID': i,
                'first_name': f'User{i}',
                'last_name': f'Lastname{i}',
                'email': f'user{i}@example.com',
                'occupation': ['Engineer', 'Doctor', 'Teacher', 'Artist', 'Manager'][i % 5],
                'salary': 50000 + (i * 1000),
                'city': ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix'][i % 5],
                'age': 25 + (i % 40),
                'hire_date': (datetime.now() - timedelta(days=i*10)).strftime('%Y-%m-%d'),
                'is_active': i % 2 == 0
            }
            for i in range(1, 51)  # Create 50 sample records
        ]
        
        try:
            with open(self.config.fallback_file, 'w') as f:
                json.dump({
                    'status': 'success',
                    'data': sample_data,
                    'count': len(sample_data),
                    'timestamp': datetime.now().isoformat(),
                    'source': 'generated_sample'
                }, f, indent=2)
            
            logger.info(f"Created sample data file: {self.config.fallback_file}")
            return True
        except Exception as e:
            logger.error(f"Failed to create sample data file: {e}")
            return False
    
    @contextmanager
    def get_db_connection(self):
        """Context manager for database connections with multiple connector support"""
        connection = None
        try:
            if self.db_connector_type == "pymysql":
                import pymysql
                connection = pymysql.connect(
                    host=self.config.db_host,
                    port=self.config.db_port,
                    database=self.config.db_name,
                    user=self.config.db_user,
                    password=self.config.db_password,
                    charset='utf8mb4',
                    autocommit=False
                )
            elif self.db_connector_type == "mysql-connector":
                connection = mysql.connector.connect(
                    host=self.config.db_host,
                    port=self.config.db_port,
                    database=self.config.db_name,
                    user=self.config.db_user,
                    password=self.config.db_password,
                    auth_plugin='mysql_native_password'  # Use native password
                )
            elif self.db_connector_type == "sqlite":
                connection = sqlite3.connect(f"{self.config.db_name}.db")
            else:
                raise ValueError(f"Unknown database connector: {self.db_connector_type}")
                
            yield connection
            
        except Exception as e:
            logger.error(f"Database connection error ({self.db_connector_type}): {e}")
            raise
        finally:
            if connection:
                if self.db_connector_type in ["pymysql", "mysql-connector"]:
                    if hasattr(connection, 'is_connected') and connection.is_connected():
                        connection.close()
                    elif hasattr(connection, 'close'):
                        connection.close()
                elif self.db_connector_type == "sqlite":
                    connection.close()
    
    def create_sqlalchemy_engine(self):
        """Create SQLAlchemy engine with proper connector"""
        try:
            if self.db_connector_type == "pymysql":
                connection_string = (
                    f"mysql+pymysql://{self.config.db_user}:{self.config.db_password}"
                    f"@{self.config.db_host}:{self.config.db_port}/{self.config.db_name}"
                    f"?charset=utf8mb4"
                )
            elif self.db_connector_type == "mysql-connector":
                connection_string = (
                    f"mysql+mysqlconnector://{self.config.db_user}:{self.config.db_password}"
                    f"@{self.config.db_host}:{self.config.db_port}/{self.config.db_name}"
                    f"?auth_plugin=mysql_native_password"
                )
            elif self.db_connector_type == "sqlite":
                connection_string = f"sqlite:///{self.config.db_name}.db"
            else:
                raise ValueError(f"Unknown database connector: {self.db_connector_type}")
            
            self.engine = create_engine(connection_string, echo=False)
            logger.info(f"SQLAlchemy engine created successfully using {self.db_connector_type}")
            
            # Test connection
            with self.engine.connect() as conn:
                if self.db_connector_type == "sqlite":
                    conn.execute(text("SELECT 1"))
                else:
                    conn.execute(text("SELECT 1"))
            logger.info("Database connection test successful")
            
        except Exception as e:
            logger.error(f"Failed to create SQLAlchemy engine: {e}")
            # Try fallback to SQLite if MySQL fails
            if self.db_connector_type != "sqlite":
                logger.info("Falling back to SQLite database")
                self.db_connector_type = "sqlite"
                self.stats['db_connector'] = "sqlite"
                try:
                    connection_string = f"sqlite:///{self.config.db_name}.db"
                    self.engine = create_engine(connection_string, echo=False)
                    logger.info("SQLite fallback successful")
                except Exception as sqlite_error:
                    logger.error(f"SQLite fallback also failed: {sqlite_error}")
                    raise
            else:
                raise
    
    def extract_from_file(self, filepath: str) -> pd.DataFrame:
        """Extract data from JSON file"""
        try:
            logger.info(f"Extracting data from file: {filepath}")
            
            if not os.path.exists(filepath):
                logger.info("Sample data file not found. Creating one...")
                if not self.create_sample_data_file():
                    raise Exception("Failed to create sample data file")
            
            with open(filepath, 'r') as f:
                data = json.load(f)
            
            # Handle different file formats
            if isinstance(data, dict):
                if 'data' in data:
                    records = data['data']
                elif 'results' in data:
                    records = data['results']
                else:
                    records = [data]  # Single record
            else:
                records = data
            
            df = pd.DataFrame(records)
            self.stats['data_source'] = 'file'
            self.stats['extracted_rows'] = len(df)
            
            logger.info(f"Successfully extracted {len(df)} rows from file")
            return df
            
        except Exception as e:
            logger.error(f"Failed to extract data from file {filepath}: {e}")
            raise
    
    def extract_data_from_api(self, url: Optional[str] = None) -> pd.DataFrame:
        """Extract data from API with retry logic and file fallback"""
        api_url = url or self.config.api_url
        
        # First try API
        for attempt in range(self.config.max_retries):
            try:
                logger.info(f"Attempting to extract data from API (attempt {attempt + 1}/{self.config.max_retries})")
                
                response = requests.get(
                    api_url,
                    timeout=self.config.api_timeout,
                    headers={'Accept': 'application/json'}
                )
                response.raise_for_status()
                
                data = response.json()
                
                # Handle different API response formats
                if isinstance(data, dict):
                    if 'data' in data:
                        records = data['data']
                    elif 'results' in data:
                        records = data['results']
                    else:
                        records = data
                else:
                    records = data
                
                df = pd.DataFrame(records)
                self.stats['extracted_rows'] = len(df)
                self.stats['data_source'] = 'api'
                
                logger.info(f"Successfully extracted {len(df)} rows from API")
                return df
                
            except requests.exceptions.RequestException as e:
                logger.warning(f"API request failed (attempt {attempt + 1}): {e}")
                if attempt < self.config.max_retries - 1:
                    time.sleep(self.config.retry_delay)
                else:
                    logger.error(f"All API attempts failed: {e}")
        
        # If API fails and fallback is enabled, try file
        if self.config.use_fallback:
            logger.info("API failed. Trying fallback data source...")
            try:
                return self.extract_from_file(self.config.fallback_file)
            except Exception as file_error:
                logger.error(f"Fallback file extraction also failed: {file_error}")
                self.stats['errors'].append(f"Both API and file extraction failed")
                raise Exception(f"Both API extraction and file fallback failed")
        else:
            self.stats['errors'].append(f"API extraction failed and fallback disabled")
            raise Exception(f"Failed to fetch data from API after {self.config.max_retries} attempts")
    
    def validate_data(self, df: pd.DataFrame, stage: str) -> bool:
        """Validate data at different stages of the pipeline"""
        if not self.config.validation_enabled:
            return True
            
        try:
            # Basic validations
            if df.empty:
                raise ValueError(f"Empty dataframe at {stage} stage")
            
            # Check for required columns (customize based on your data structure)
            required_columns = ['ID'] if 'ID' in df.columns else []
            missing_columns = set(required_columns) - set(df.columns)
            if missing_columns:
                raise ValueError(f"Missing required columns at {stage}: {missing_columns}")
            
            logger.info(f"Data validation passed at {stage} stage")
            return True
            
        except Exception as e:
            logger.error(f"Data validation failed at {stage}: {e}")
            self.stats['errors'].append(f"Validation error at {stage}: {e}")
            return False
    
    def transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transform data with comprehensive cleaning and validation"""
        try:
            logger.info(f"Starting data transformation with {len(df)} rows")
            original_count = len(df)
            
            # Create a copy to avoid modifying original data
            df_transformed = df.copy()
            
            # 1. Handle missing values
            logger.info("Handling missing values...")
            missing_before = df_transformed.isnull().sum().sum()
            
            # Drop rows where all values are null
            df_transformed = df_transformed.dropna(how='all')
            
            # Fill missing values based on column type
            for column in df_transformed.columns:
                if df_transformed[column].dtype in ['object', 'string']:
                    df_transformed[column] = df_transformed[column].fillna('Unknown')
                elif df_transformed[column].dtype in ['int64', 'float64']:
                    df_transformed[column] = df_transformed[column].fillna(0)
            
            missing_after = df_transformed.isnull().sum().sum()
            logger.info(f"Handled {missing_before - missing_after} missing values")
            
            # 2. Remove duplicates
            duplicates_before = df_transformed.duplicated().sum()
            df_transformed = df_transformed.drop_duplicates()
            duplicates_removed = duplicates_before
            logger.info(f"Removed {duplicates_removed} duplicate rows")
            
            # 3. Standardize column names
            df_transformed.columns = df_transformed.columns.str.strip().str.replace(' ', '_').str.title()
            
            # 4. Data type conversions
            if 'Id' in df_transformed.columns:
                try:
                    df_transformed['Id'] = pd.to_numeric(df_transformed['Id'], errors='coerce').astype('Int64')
                except Exception as e:
                    logger.warning(f"Could not convert ID to integer: {e}")
            
            # 5. String transformations
            string_columns = df_transformed.select_dtypes(include=['object']).columns
            for col in string_columns:
                if col.lower() in ['name', 'occupation', 'city', 'country', 'first_name', 'last_name']:
                    df_transformed[col] = df_transformed[col].str.strip().str.title()
                elif col.lower() in ['email']:
                    df_transformed[col] = df_transformed[col].str.strip().str.lower()
            
            # 6. Add metadata columns
            df_transformed['Etl_Processed_At'] = datetime.now()
            df_transformed['Etl_Source'] = self.stats['data_source'] or 'unknown'
            
            # 7. Validate transformed data
            if not self.validate_data(df_transformed, 'transform'):
                raise Exception("Data validation failed after transformation")
            
            final_count = len(df_transformed)
            self.stats['transformed_rows'] = final_count
            
            logger.info(f"Transformation completed: {original_count} -> {final_count} rows")
            logger.info(f"Data shape after transformation: {df_transformed.shape}")
            
            return df_transformed
            
        except Exception as e:
            logger.error(f"Data transformation failed: {e}")
            self.stats['errors'].append(f"Transformation error: {e}")
            raise
    
    def backup_existing_data(self, table_name: str) -> bool:
        """Create backup of existing data before loading new data"""
        if not self.config.backup_enabled:
            return True
            
        try:
            backup_table = f"{table_name}_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            with self.get_db_connection() as conn:
                cursor = conn.cursor()
                
                if self.db_connector_type == "sqlite":
                    # SQLite backup
                    cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'")
                    if cursor.fetchone():
                        cursor.execute(f"CREATE TABLE {backup_table} AS SELECT * FROM {table_name}")
                        conn.commit()
                        logger.info(f"Created backup table: {backup_table}")
                    else:
                        logger.info(f"No existing table {table_name} to backup")
                else:
                    # MySQL backup
                    cursor.execute(f"SHOW TABLES LIKE '{table_name}'")
                    if cursor.fetchone():
                        cursor.execute(f"CREATE TABLE {backup_table} AS SELECT * FROM {table_name}")
                        conn.commit()
                        logger.info(f"Created backup table: {backup_table}")
                    else:
                        logger.info(f"No existing table {table_name} to backup")
            
            return True
            
        except Exception as e:
            logger.error(f"Backup creation failed: {e}")
            return False
    
    def load_to_database(self, df: pd.DataFrame, table_name: Optional[str] = None) -> bool:
        """Load data to database with chunking and error handling"""
        target_table = table_name or self.config.table_name
        
        try:
            logger.info(f"Starting data load to {self.db_connector_type.upper()} table '{target_table}'")
            
            # Create SQLAlchemy engine if not exists
            if not self.engine:
                self.create_sqlalchemy_engine()
            
            # Create backup if enabled
            if self.config.backup_enabled:
                self.backup_existing_data(target_table)
            
            # Load data in chunks if dataset is large
            total_rows = len(df)
            if total_rows > self.config.chunk_size:
                logger.info(f"Loading data in chunks of {self.config.chunk_size}")
                
                for i in range(0, total_rows, self.config.chunk_size):
                    chunk = df.iloc[i:i + self.config.chunk_size]
                    chunk.to_sql(
                        target_table,
                        con=self.engine,
                        if_exists='replace' if i == 0 else 'append',
                        index=False,
                        method='multi'
                    )
                    logger.info(f"Loaded chunk {i//self.config.chunk_size + 1} ({len(chunk)} rows)")
            else:
                df.to_sql(
                    target_table,
                    con=self.engine,
                    if_exists='replace',
                    index=False,
                    method='multi'
                )
            
            self.stats['loaded_rows'] = total_rows
            logger.info(f"Successfully loaded {total_rows} rows into {self.db_connector_type.upper()} table '{target_table}'")
            
            # Validate loaded data
            return self.validate_loaded_data(target_table, total_rows)
            
        except SQLAlchemyError as e:
            logger.error(f"SQLAlchemy error during data load: {e}")
            self.stats['errors'].append(f"Load error: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error during data load: {e}")
            self.stats['errors'].append(f"Load error: {e}")
            return False
    
    def validate_loaded_data(self, table_name: str, expected_count: int) -> bool:
        """Validate that data was loaded correctly"""
        try:
            with self.get_db_connection() as conn:
                cursor = conn.cursor()
                
                if self.db_connector_type == "sqlite":
                    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
                else:
                    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
                    
                result = cursor.fetchone()
                actual_count = result[0] if result else 0
                
                if actual_count == expected_count:
                    logger.info(f"Data validation passed: {actual_count} rows in database")
                    return True
                else:
                    logger.error(f"Data validation failed: expected {expected_count}, found {actual_count}")
                    return False
                    
        except Exception as e:
            logger.error(f"Failed to validate loaded data: {e}")
            return False
    
    def generate_report(self) -> Dict[str, Any]:
        """Generate ETL pipeline execution report"""
        duration = None
        if self.stats['start_time'] and self.stats['end_time']:
            duration = (self.stats['end_time'] - self.stats['start_time']).total_seconds()
        
        report = {
            'execution_time': {
                'start': self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
                'end': self.stats['end_time'].isoformat() if self.stats['end_time'] else None,
                'duration_seconds': duration
            },
            'data_statistics': {
                'extracted_rows': self.stats['extracted_rows'],
                'transformed_rows': self.stats['transformed_rows'],
                'loaded_rows': self.stats['loaded_rows'],
                'data_source': self.stats['data_source'],
                'database_connector': self.stats['db_connector']
            },
            'success': len(self.stats['errors']) == 0,
            'errors': self.stats['errors']
        }
        
        return report
    
    def save_report(self, report: Dict[str, Any], filename: Optional[str] = None):
        """Save execution report to file"""
        if not filename:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"etl_report_{timestamp}.json"
        
        try:
            with open(filename, 'w') as f:
                json.dump(report, f, indent=2, default=str)
            logger.info(f"Report saved to {filename}")
        except Exception as e:
            logger.error(f"Failed to save report: {e}")
    
    def run_pipeline(self) -> bool:
        """Execute the complete ETL pipeline"""
        self.stats['start_time'] = datetime.now()
        logger.info("=" * 50)
        logger.info("ETL Pipeline Started")
        logger.info(f"Database Connector: {self.db_connector_type}")
        logger.info("=" * 50)
        
        try:
            # Extract
            logger.info("EXTRACT phase started")
            df_extracted = self.extract_data_from_api()
            
            if not self.validate_data(df_extracted, 'extract'):
                raise Exception("Data validation failed at extract stage")
            
            # Transform
            logger.info("TRANSFORM phase started")
            df_transformed = self.transform_data(df_extracted)
            
            # Load
            logger.info("LOAD phase started")
            success = self.load_to_database(df_transformed)
            
            if not success:
                raise Exception("Data loading failed")
            
            self.stats['end_time'] = datetime.now()
            
            # Generate and save report
            report = self.generate_report()
            self.save_report(report)
            
            logger.info("=" * 50)
            logger.info("ETL Pipeline Completed Successfully")
            logger.info(f"Data source: {self.stats['data_source']}")
            logger.info(f"Database: {self.stats['db_connector']}")
            logger.info(f"Processed {self.stats['loaded_rows']} rows in {report['execution_time']['duration_seconds']:.2f} seconds")
            logger.info("=" * 50)
            
            return True
            
        except Exception as e:
            self.stats['end_time'] = datetime.now()
            self.stats['errors'].append(str(e))
            
            logger.error("=" * 50)
            logger.error("ETL Pipeline Failed")
            logger.error(f"Error: {e}")
            logger.error("=" * 50)
            
            # Still generate report for failed runs
            report = self.generate_report()
            self.save_report(report)
            
            return False

def main():
    """Main function"""
    try:
        # Load configuration
        config = ETLConfig.from_env()
        
        # Create and run pipeline
        pipeline = ETLPipeline(config)
        success = pipeline.run_pipeline()
        
        if success:
            logger.info("ETL Pipeline executed successfully")
            sys.exit(0)
        else:
            logger.error("ETL Pipeline failed")
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("ETL Pipeline interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"ETL Pipeline failed with unexpected error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='ETL Pipeline with Database Connector Options')
    parser.add_argument('--mode', choices=['run', 'schedule'], default='run',
                      help='Mode: run once or run on schedule')
    parser.add_argument('--db-connector', choices=['auto', 'pymysql', 'mysql-connector', 'sqlite'], 
                      default='auto', help='Database connector to use')
    
    args = parser.parse_args()
    
    # Override config if specified
    if args.db_connector != 'auto':
        os.environ['ETL_DB_CONNECTOR'] = args.db_connector
    
    main()