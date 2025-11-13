import requests
import pandas as pd
from typing import Dict, List, Optional
from datetime import datetime, timedelta
import time
from airflow.hooks.base import BaseHook


class APIExtractor:
    """Base class for API data extraction."""
    
    def __init__(
        self, 
        source_name: str,
        config: dict,
        execution_date: str,
    ):
        self.source_name = source_name
        self.config = config
        self.execution_date = execution_date
        self.connection = self._get_connection()
        
    def _get_connection(self):
        """Get Airflow connection for authentication."""
        conn_id = self.config.get('connection_id')
        if conn_id:
            return BaseHook.get_connection(conn_id)
        return None
    
    def _get_auth_headers(self) -> dict:
        """Build authentication headers based on auth type."""
        auth_type = self.config['api_config'].get('auth_type')
        headers = {'Content-Type': 'application/json'}
        
        if auth_type == 'bearer_token' and self.connection:
            headers['Authorization'] = f"Bearer {self.connection.password}"
        elif auth_type == 'api_key' and self.connection:
            headers['Authorization'] = f"Bearer {self.connection.password}"
        
        return headers
    
    def _handle_rate_limit(self, response):
        """Handle API rate limiting with exponential backoff."""
        if response.status_code == 429:  # Too Many Requests
            retry_after = int(response.headers.get('Retry-After', 60))
            print(f"Rate limited. Waiting {retry_after} seconds...")
            time.sleep(retry_after)
            return True
        return False
    
    def _make_request(
        self, 
        endpoint: str, 
        params: dict = None,
        max_retries: int = 3
    ) -> dict:
        """Make API request with retry logic."""
        base_url = self.config['api_config']['base_url']
        url = f"{base_url}{endpoint}"
        headers = self._get_auth_headers()
        
        for attempt in range(max_retries):
            try:
                response = requests.get(
                    url, 
                    headers=headers, 
                    params=params,
                    timeout=30
                )
                
                if self._handle_rate_limit(response):
                    continue
                
                response.raise_for_status()
                return response.json()
                
            except requests.exceptions.RequestException as e:
                print(f"Request failed (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt == max_retries - 1:
                    raise
                time.sleep(2 ** attempt)  # Exponential backoff
        
        return {}
    
    def _get_date_range(self) -> tuple:
        """Calculate date range for incremental extraction."""
        extraction_config = self.config.get('extraction_config', {})
        
        if extraction_config.get('incremental'):
            # For incremental loads, get yesterday's data
            end_date = datetime.strptime(self.execution_date, '%Y-%m-%d')
            start_date = end_date - timedelta(days=1)
            
            # Handle lookback for late-arriving data
            lookback_days = extraction_config.get('lookback_days', 0)
            if lookback_days:
                start_date = start_date - timedelta(days=lookback_days)
        else:
            # Full load - get all data
            start_date = None
            end_date = datetime.strptime(self.execution_date, '%Y-%m-%d')
        
        return start_date, end_date
    
    def extract_table(self, table_name: str) -> pd.DataFrame:
        """Extract data for a specific table."""
        print(f"Extracting {table_name} from {self.source_name}...")
        
        endpoint = self.config['api_config']['endpoints'].get(table_name)
        if not endpoint:
            raise ValueError(f"No endpoint configured for table: {table_name}")
        
        start_date, end_date = self._get_date_range()
        
        # Build query parameters
        params = {
            'limit': self.config['extraction_config'].get('batch_size', 1000),
        }
        
        if start_date:
            params['start_date'] = start_date.strftime('%Y-%m-%d')
        if end_date:
            params['end_date'] = end_date.strftime('%Y-%m-%d')
        
        # Make API call
        data = self._make_request(endpoint, params)
        
        # Convert to DataFrame
        if isinstance(data, dict) and 'data' in data:
            df = pd.DataFrame(data['data'])
        elif isinstance(data, list):
            df = pd.DataFrame(data)
        else:
            df = pd.DataFrame()
        
        print(f"✓ Extracted {len(df)} rows from {table_name}")
        return df
    
    def save_to_lakehouse(self, df: pd.DataFrame, table_name: str):
        """Save extracted data to data lakehouse."""
        if df.empty:
            print(f"No data to save for {table_name}")
            return
        
        output_path = self.config['output_path']
        file_format = self.config.get('file_format', 'parquet')
        partition_cols = self.config.get('partition_by', [])
        
        # Add metadata columns
        df['_extracted_at'] = datetime.now()
        df['_execution_date'] = self.execution_date
        df['_source'] = self.source_name
        
        # Add partition columns if they don't exist
        if 'year' in partition_cols:
            df['year'] = pd.to_datetime(df['_execution_date']).dt.year
        if 'month' in partition_cols:
            df['month'] = pd.to_datetime(df['_execution_date']).dt.month
        if 'day' in partition_cols:
            df['day'] = pd.to_datetime(df['_execution_date']).dt.day
        
        # Save based on format
        file_path = f"{output_path}/{table_name}"
        
        if file_format == 'parquet':
            df.to_parquet(
                file_path,
                partition_cols=partition_cols if partition_cols else None,
                engine='pyarrow',
                compression='snappy'
            )
        elif file_format == 'csv':
            df.to_csv(f"{file_path}.csv", index=False)
        
        print(f"✓ Saved {len(df)} rows to {file_path}")
    
    def extract_all_tables(self) -> Dict[str, pd.DataFrame]:
        """Extract all tables for this source."""
        tables = self.config.get('tables', [])
        results = {}
        
        for table_name in tables:
            df = self.extract_table(table_name)
            self.save_to_lakehouse(df, table_name)
            results[table_name] = df
        
        return results


def extract_source_data(source_name: str, config: dict, execution_date: str) -> dict:
    """
    Main extraction function called by Airflow tasks.
    
    Args:
        source_name: Name of the data source
        config: Source configuration dict
        execution_date: Execution date for the DAG run
    
    Returns:
        dict: Extraction results with metadata
    """
    extractor = APIExtractor(source_name, config, execution_date)
    tables_data = extractor.extract_all_tables()
    
    return {
        'source': source_name,
        'execution_date': execution_date,
        'tables_extracted': list(tables_data.keys()),
        'total_rows': sum(len(df) for df in tables_data.values()),
        'extraction_timestamp': datetime.now().isoformat(),
        'status': 'success'
    }