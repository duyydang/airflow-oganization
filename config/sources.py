import os
from typing import Dict, List

# Base paths
BASE_OUTPUT_PATH = os.getenv('LAKEHOUSE_PATH', '/tmp/lakehouse')
RAW_DATA_PATH = f"{BASE_OUTPUT_PATH}/raw"
CLEANED_DATA_PATH = f"{BASE_OUTPUT_PATH}/cleaned"

# Data source configurations
DATA_SOURCES: Dict[str, dict] = {
    'shopify': {
        'name': 'Shopify',
        'type': 'rest_api',
        'connection_id': 'shopify_conn',  # Airflow connection ID
        'api_config': {
            'base_url': 'https://api.shopify.com/v1',
            'endpoints': {
                'orders': '/orders',
                'customers': '/customers',
                'products': '/products',
            },
            'auth_type': 'bearer_token',
            'rate_limit': 40,  # requests per second
        },
        'tables': ['orders', 'customers', 'products'],
        'output_path': f"{RAW_DATA_PATH}/shopify/",
        'file_format': 'parquet',
        'partition_by': ['year', 'month', 'day'],
        'extraction_config': {
            'incremental': True,
            'date_column': 'created_at',
            'batch_size': 1000,
        }
    },
    
    'stripe': {
        'name': 'Stripe',
        'type': 'rest_api',
        'connection_id': 'stripe_conn',
        'api_config': {
            'base_url': 'https://api.stripe.com/v1',
            'endpoints': {
                'charges': '/charges',
                'refunds': '/refunds',
                'customers': '/customers',
            },
            'auth_type': 'api_key',
            'rate_limit': 25,
        },
        'tables': ['charges', 'refunds', 'customers'],
        'output_path': f"{RAW_DATA_PATH}/stripe/",
        'file_format': 'parquet',
        'partition_by': ['year', 'month', 'day'],
        'extraction_config': {
            'incremental': True,
            'date_column': 'created',
            'batch_size': 500,
        }
    },
    
    'google_analytics': {
        'name': 'Google Analytics',
        'type': 'google_api',
        'connection_id': 'google_analytics_conn',
        'api_config': {
            'property_id': os.getenv('GA_PROPERTY_ID'),
            'metrics': ['sessions', 'pageviews', 'conversions', 'bounceRate'],
            'dimensions': ['date', 'country', 'deviceCategory'],
            'auth_type': 'oauth2',
        },
        'tables': ['sessions', 'pageviews', 'conversions'],
        'output_path': f"{RAW_DATA_PATH}/google_analytics/",
        'file_format': 'parquet',
        'partition_by': ['year', 'month', 'day'],
        'extraction_config': {
            'incremental': True,
            'lookback_days': 3,  # Re-process last 3 days for late data
        }
    },
    
    'facebook_ads': {
        'name': 'Facebook Ads',
        'type': 'rest_api',
        'connection_id': 'facebook_ads_conn',
        'api_config': {
            'base_url': 'https://graph.facebook.com/v18.0',
            'account_id': os.getenv('FB_AD_ACCOUNT_ID'),
            'auth_type': 'oauth2',
            'rate_limit': 200,
        },
        'tables': ['campaigns', 'adsets', 'ads', 'insights'],
        'output_path': f"{RAW_DATA_PATH}/facebook_ads/",
        'file_format': 'parquet',
        'partition_by': ['year', 'month', 'day'],
        'extraction_config': {
            'incremental': True,
            'date_column': 'date_start',
            'batch_size': 100,
        }
    },
}

# Source groups for easier access
PAYMENT_SOURCES = ['shopify', 'stripe']
MARKETING_SOURCES = ['google_analytics', 'facebook_ads']
ALL_SOURCES = list(DATA_SOURCES.keys())


def get_source_config(source_name: str) -> dict:
    """Get configuration for a specific source."""
    if source_name not in DATA_SOURCES:
        raise ValueError(f"Unknown source: {source_name}")
    return DATA_SOURCES[source_name]


def get_sources_by_type(source_type: str) -> List[str]:
    """Get all sources of a specific type."""
    return [
        name for name, config in DATA_SOURCES.items() 
        if config['type'] == source_type
    ]


def get_source_tables(source_name: str) -> List[str]:
    """Get list of tables for a source."""
    config = get_source_config(source_name)
    return config['tables']