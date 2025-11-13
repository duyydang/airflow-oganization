import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

from config.sources import PAYMENT_SOURCES  # Just payment sources
from config.settings import DEFAULT_DAG_ARGS, SCHEDULES
from task_groups.extraction_group import create_extraction_group
from task_groups.transformation_group import create_transformation_group
from task_groups.reporting_group import create_priority_reporting_group
from utils.notifications import send_pipeline_summary


# ============================================================================
# Example 1: Simple Payment Processing Pipeline
# ============================================================================

with DAG(
    dag_id='payment_processing_pipeline',
    description='Process only payment sources (Shopify + Stripe)',
    schedule_interval=SCHEDULES['hourly'],  # Run hourly
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_DAG_ARGS,
    tags=['payments', 'hourly']
) as payment_dag:
    
    start = EmptyOperator(task_id='start')
    
    @task
    def get_params(**context):
        return {'execution_date': context['ds']}
    
    params = get_params()
    
    # Extract only from payment sources (Shopify + Stripe)
    extractions = create_extraction_group(
        source_names=PAYMENT_SOURCES,  # From config!
        execution_date=params['execution_date']
    )
    
    # Clean the data
    cleaned = create_transformation_group(extractions)
    
    # Generate only priority 1 reports (most important)
    reports = create_priority_reporting_group(cleaned, priority=1)
    
    notification = send_pipeline_summary(reports, params)
    
    end = EmptyOperator(task_id='end')
    
    start >> params >> extractions >> cleaned >> reports >> notification >> end


# ============================================================================
# Example 2: Single Source Pipeline
# ============================================================================

with DAG(
    dag_id='shopify_only_pipeline',
    description='Process only Shopify data',
    schedule_interval='*/15 * * * *',  # Every 15 minutes
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_DAG_ARGS,
    tags=['shopify', 'realtime']
) as shopify_dag:
    
    start = EmptyOperator(task_id='start')
    
    @task
    def get_params(**context):
        return {'execution_date': context['ds']}
    
    params = get_params()
    
    # Extract only Shopify
    extractions = create_extraction_group(
        source_names=['shopify'],  # Just one source
        execution_date=params['execution_date']
    )
    
    # Clean and generate reports only for Shopify-dependent reports
    from task_groups.reporting_group import create_source_based_reporting_group
    
    cleaned = create_transformation_group(extractions)
    reports = create_source_based_reporting_group('shopify', cleaned)
    
    end = EmptyOperator(task_id='end')
    
    start >> params >> extractions >> cleaned >> reports >> end


# ============================================================================
# Example 3: Custom Task Group
# ============================================================================

with DAG(
    dag_id='custom_processing_pipeline',
    description='Pipeline with custom processing steps',
    schedule_interval=SCHEDULES['daily'],
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_DAG_ARGS,
    tags=['custom']
) as custom_dag:
    
    from airflow.decorators import task_group
    
    @task
    def get_params(**context):
        return {'execution_date': context['ds']}
    
    params = get_params()
    
    # Use existing extraction
    extractions = create_extraction_group(['shopify', 'stripe'], params['execution_date'])
    
    # Create a custom processing task group
    @task_group(group_id='custom_processing')
    def custom_processing_group(extractions: dict):
        """Custom processing logic specific to this pipeline."""
        
        @task
        def enrich_data(extraction_result: dict) -> dict:
            """Add custom enrichment logic here."""
            print(f"Enriching {extraction_result['source']}...")
            extraction_result['enriched'] = True
            return extraction_result
        
        @task
        def aggregate_data(enriched_results: list) -> dict:
            """Custom aggregation logic."""
            print("Aggregating enriched data...")
            return {'aggregated': True, 'results': enriched_results}
        
        # Process each source
        enriched = [enrich_data(result) for result in extractions.values()]
        aggregated = aggregate_data(enriched)
        
        return aggregated
    
    # Use custom task group
    processed = custom_processing_group(extractions)
    
    @task
    def save_results(processed_data: dict):
        """Save final results."""
        print(f"Saving results: {processed_data}")
        return "Success"
    
    final = save_results(processed)


# ============================================================================
# Example 4: Conditional Pipeline (Advanced)
# ============================================================================

with DAG(
    dag_id='conditional_pipeline',
    description='Pipeline with conditional logic',
    schedule_interval=SCHEDULES['daily'],
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_DAG_ARGS,
    tags=['conditional', 'advanced']
) as conditional_dag:
    
    from airflow.operators.python import BranchPythonOperator
    
    @task
    def check_data_volume(**context):
        """Check if we need full or incremental processing."""
        # In real implementation, query your data warehouse
        is_full_load_day = context['execution_date'].day == 1  # 1st of month
        
        if is_full_load_day:
            return 'full_load_branch'
        else:
            return 'incremental_load_branch'
    
    branch = check_data_volume()
    
    @task
    def full_load():
        """Full historical load."""
        print("Running FULL load...")
        return "full_load_complete"
    
    @task
    def incremental_load():
        """Incremental load."""
        print("Running INCREMENTAL load...")
        return "incremental_load_complete"
    
    full_task = full_load()
    incremental_task = incremental_load()
    
    # Set up branching
    # (In real DAG, you'd use proper branching operators)


"""
Key Takeaways:
==============

1. Creating new pipelines is FAST
   - Reuse existing task groups
   - Just configure what you need
   - < 50 lines for most pipelines

2. Easy to customize
   - Mix and match task groups
   - Add custom logic where needed
   - Override configurations

3. Consistent patterns
   - All pipelines follow same structure
   - Easy for team members to understand
   - Reduced maintenance burden

4. Configuration-driven
   - Change sources in config/sources.py
   - Change reports in config/reports.py
   - No DAG changes needed

5. Testable and maintainable
   - Each component is independent
   - Easy to test in isolation
   - Clear separation of concerns
"""