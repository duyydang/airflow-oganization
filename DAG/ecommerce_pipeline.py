import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

# Import configurations
from config.sources import ALL_SOURCES
from config.reports import REPORTS
from config.settings import DEFAULT_DAG_ARGS, SCHEDULES

# Import reusable task groups
from task_groups.extraction_group import create_extraction_group
from task_groups.transformation_group import create_transformation_with_quality_group
from task_groups.reporting_group import create_reporting_group

# Import utilities
from utils.notifications import send_pipeline_summary


# ============================================================================
# DAG Definition - Notice how clean this is!
# ============================================================================

with DAG(
    dag_id='ecommerce_data_pipeline',
    description='Multi-source e-commerce analytics pipeline',
    schedule_interval=SCHEDULES['daily'],  # Configuration from settings
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_DAG_ARGS,  # Configuration from settings
    tags=['ecommerce', 'analytics', 'production']
) as dag:
    
    # ========================================================================
    # Pipeline Start
    # ========================================================================
    
    start = EmptyOperator(task_id='pipeline_start')
    
    @task
    def get_execution_params(**context):
        """Get execution parameters for the pipeline."""
        execution_date = context['ds']  # YYYY-MM-DD format
        return {
            'execution_date': execution_date,
            'dag_run_id': context['dag_run'].run_id,
            'sources_to_extract': ALL_SOURCES,
        }
    
    params = get_execution_params()
    
    # ========================================================================
    # Stage 1: Extract from all sources (PARALLEL)
    # ========================================================================
    
    # This creates extraction tasks for ALL sources defined in config/sources.py
    # All sources extract in PARALLEL automatically
    extractions = create_extraction_group(
        source_names=ALL_SOURCES,
        execution_date=params['execution_date']
    )
    
    # ========================================================================
    # Stage 2: Clean and validate data (PARALLEL)
    # ========================================================================
    
    # This creates cleaning tasks for all extracted data
    # Each cleaning task runs in PARALLEL and includes quality checks
    cleaned_data = create_transformation_with_quality_group(extractions)
    
    # ========================================================================
    # Stage 3: Generate reports (PARALLEL)
    # ========================================================================
    
    # This creates report generation tasks for all reports in config/reports.py
    # All reports run in PARALLEL
    reports = create_reporting_group(cleaned_data)
    
    # ========================================================================
    # Stage 4: Send notifications
    # ========================================================================
    
    @task
    def send_success_notification(reports: list, params: dict):
        """Send notification with pipeline summary."""
        return send_pipeline_summary(reports, params)
    
    notification = send_success_notification(reports, params)
    
    # ========================================================================
    # Pipeline End
    # ========================================================================
    
    end = EmptyOperator(task_id='pipeline_end')
    
    # ========================================================================
    # Define Pipeline Flow
    # ========================================================================
    
    # This is the entire pipeline in 3 lines!
    start >> params >> extractions >> cleaned_data >> reports >> notification >> end


# ============================================================================
# That's it! The entire DAG definition is < 100 lines
# All complexity is hidden in reusable modules
# ============================================================================

"""
Benefits of this structure:

1. CLEAN DAG FILE
   - Only ~100 lines
   - Easy to understand the flow
   - No business logic mixed in

2. REUSABLE COMPONENTS
   - Task groups can be used in other DAGs
   - Just import and use: create_extraction_group(...)

3. EASY CONFIGURATION
   - Add new source? → Edit config/sources.py
   - Add new report? → Edit config/reports.py
   - Change schedule? → Edit config/settings.py
   - Zero DAG code changes needed!

4. TESTABLE
   - Each module can be unit tested separately
   - Mock configs for testing
   - No need to run Airflow for tests

5. MAINTAINABLE
   - Clear separation of concerns
   - Easy to find where to make changes
   - Can work on different modules independently

6. SCALABLE
   - Add 10 more sources? No DAG changes
   - Add 20 more reports? No DAG changes
   - All parallelization is automatic
"""