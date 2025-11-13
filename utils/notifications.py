import requests
from typing import List, Dict
from datetime import datetime
from config.settings import SLACK_WEBHOOK, SLACK_CHANNEL


def send_slack_message(message: str, channel: str = SLACK_CHANNEL) -> bool:
    """
    Send a message to Slack.
    
    Args:
        message: Message text to send
        channel: Slack channel to post to
    
    Returns:
        bool: True if successful, False otherwise
    """
    if not SLACK_WEBHOOK:
        print("Slack webhook not configured, skipping notification")
        return False
    
    try:
        payload = {
            'channel': channel,
            'text': message,
            'username': 'Airflow Bot',
            'icon_emoji': ':robot_face:'
        }
        
        response = requests.post(SLACK_WEBHOOK, json=payload, timeout=10)
        response.raise_for_status()
        
        print(f"✓ Slack notification sent to {channel}")
        return True
        
    except Exception as e:
        print(f"✗ Failed to send Slack notification: {e}")
        return False


def format_pipeline_summary(reports: List[dict], params: Dict) -> str:
    """
    Format pipeline execution summary as text.
    
    Args:
        reports: List of report generation results
        params: Pipeline execution parameters
    
    Returns:
        str: Formatted summary message
    """
    execution_date = params.get('execution_date', 'unknown')
    dag_run_id = params.get('dag_run_id', 'unknown')
    
    summary = [
        "=" * 60,
        "🎉 PIPELINE EXECUTION COMPLETED",
        "=" * 60,
        f"Execution Date: {execution_date}",
        f"DAG Run ID: {dag_run_id}",
        f"Completed At: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "",
        f"📊 Reports Generated: {len(reports)}",
        "",
    ]
    
    for report in reports:
        summary.extend([
            f"✓ {report['report_name']}",
            f"  → Table: {report['output_table']}",
            f"  → Rows: {report['total_rows_processed']:,}",
            f"  → Sources: {', '.join(report['sources_used'])}",
            "",
        ])
    
    summary.append("=" * 60)
    
    return "\n".join(summary)


def send_pipeline_summary(reports: List[dict], params: Dict) -> dict:
    """
    Send pipeline execution summary notification.
    
    Args:
        reports: List of report generation results
        params: Pipeline execution parameters
    
    Returns:
        dict: Notification status
    """
    summary_text = format_pipeline_summary(reports, params)
    
    # Print to console
    print(summary_text)
    
    # Send to Slack
    slack_sent = send_slack_message(summary_text)
    
    # Could also send email here
    # email_sent = send_email_notification(summary_text)
    
    return {
        'summary': summary_text,
        'slack_sent': slack_sent,
        'timestamp': datetime.now().isoformat(),
    }


def send_failure_notification(context: dict) -> None:
    """
    Send notification when a task fails.
    Use this as on_failure_callback in DAG default_args.
    
    Args:
        context: Airflow context dict
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception')
    
    message = [
        "🚨 TASK FAILURE ALERT",
        "",
        f"DAG: {dag_id}",
        f"Task: {task_id}",
        f"Execution Date: {execution_date}",
        f"Error: {exception}",
        "",
        "Please check the logs for more details.",
    ]
    
    send_slack_message("\n".join(message))


def send_sla_miss_notification(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    Send notification when SLA is missed.
    Use this as sla_miss_callback in DAG.
    """
    message = [
        "⚠️ SLA MISS ALERT",
        "",
        f"DAG: {dag.dag_id}",
        f"Tasks: {', '.join([task.task_id for task in task_list])}",
        "",
        "Pipeline is taking longer than expected.",
    ]
    
    send_slack_message("\n".join(message))