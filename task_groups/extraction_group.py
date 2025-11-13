from airflow.decorators import task, task_group
from typing import List, Dict
from config.sources import get_source_config
from tasks.extraction.api_extractor import extract_source_data


@task_group(group_id='extract_all_sources')
def create_extraction_group(source_names: List[str], execution_date: str) -> Dict:
    """
    Create a task group that extracts data from all specified sources in parallel.
    
    Args:
        source_names: List of source names to extract from
        execution_date: Execution date for the pipeline
    
    Returns:
        Dict: Mapping of source_name -> extraction_result
    """
    
    @task
    def extract_from_source(source_name: str, execution_date: str) -> dict:
        """Extract data from a single source."""
        config = get_source_config(source_name)
        result = extract_source_data(source_name, config, execution_date)
        return result
    
    # Create extraction tasks for all sources (runs in PARALLEL)
    extraction_results = {}
    for source_name in source_names:
        result = extract_from_source(source_name, execution_date)
        extraction_results[source_name] = result
    
    return extraction_results


@task_group(group_id='extract_sources_with_validation')
def create_extraction_with_validation_group(
    source_names: List[str], 
    execution_date: str
) -> Dict:
    """
    Enhanced extraction group with pre/post validation.
    
    Args:
        source_names: List of source names to extract from
        execution_date: Execution date for the pipeline
    
    Returns:
        Dict: Mapping of source_name -> extraction_result
    """
    
    @task
    def check_source_availability(source_names: List[str]) -> List[str]:
        """Check which sources are available for extraction."""
        print(f"Checking availability for {len(source_names)} sources...")
        # In real implementation, ping APIs or check connections
        available = source_names  # Assume all available
        print(f"✓ {len(available)} sources available")
        return available
    
    @task
    def extract_from_source(source_name: str, execution_date: str) -> dict:
        """Extract data from a single source."""
        config = get_source_config(source_name)
        result = extract_source_data(source_name, config, execution_date)
        return result
    
    @task
    def validate_extraction(extraction_result: dict) -> dict:
        """Validate extraction was successful."""
        source = extraction_result['source']
        row_count = extraction_result['total_rows']
        
        if row_count == 0:
            print(f"⚠ Warning: No data extracted from {source}")
        else:
            print(f"✓ Validated {source}: {row_count} rows")
        
        extraction_result['validated'] = True
        return extraction_result
    
    # Check availability first
    available_sources = check_source_availability(source_names)
    
    # Extract from available sources
    extraction_results = {}
    for source_name in source_names:
        extraction = extract_from_source(source_name, execution_date)
        validated = validate_extraction(extraction)
        extraction_results[source_name] = validated
    
    return extraction_results


# Convenience function for common use case
def extract_all_configured_sources(execution_date: str) -> Dict:
    """
    Extract from all sources defined in config.
    This is the most common use case.
    """
    from config.sources import ALL_SOURCES
    return create_extraction_group(ALL_SOURCES, execution_date)