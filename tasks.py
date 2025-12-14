import json
import logging
from datetime import datetime, timedelta
from celery import Task
from sqlalchemy.orm import Session

from celery_app import celery_app
from database import SessionLocal
from models import Job, JobStatus

logger = logging.getLogger(__name__)


class DatabaseTask(Task):
    """Custom task class that handles database operations and retry logic"""
    
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        """Handle task failure"""
        db = SessionLocal()
        try:
            job_id = kwargs.get('job_id')
            if job_id:
                job = db.query(Job).filter(Job.id == job_id).first()
                if job:
                    job.status = JobStatus.FAILED
                    job.last_failure_at = datetime.utcnow()
                    job.last_error = str(exc)
                    
                    # Check if we should retry
                    if job.retry_count < job.max_retries:
                        job.retry_count += 1
                        job.status = JobStatus.RETRYING
                        # Exponential backoff: 2^retry_count minutes
                        backoff_minutes = 2 ** job.retry_count
                        job.next_run_at = datetime.utcnow() + timedelta(minutes=backoff_minutes)
                        logger.info(f"Job {job_id} will retry in {backoff_minutes} minutes (attempt {job.retry_count}/{job.max_retries})")
                    else:
                        logger.error(f"Job {job_id} failed after {job.max_retries} retries")
                    
                    db.commit()
        except Exception as e:
            logger.error(f"Error handling task failure: {e}")
            db.rollback()
        finally:
            db.close()
    
    def on_success(self, retval, task_id, args, kwargs):
        """Handle task success"""
        db = SessionLocal()
        try:
            job_id = kwargs.get('job_id')
            if job_id:
                job = db.query(Job).filter(Job.id == job_id).first()
                if job:
                    job.status = JobStatus.SUCCESS
                    job.retry_count = 0  # Reset retry count on success
                    job.last_success_at = datetime.utcnow()
                    job.last_run_at = datetime.utcnow()
                    job.last_error = None
                    db.commit()
        except Exception as e:
            logger.error(f"Error handling task success: {e}")
            db.rollback()
        finally:
            db.close()


@celery_app.task(base=DatabaseTask, bind=True)
def execute_job(self, job_id: int, task_name: str, task_args: str = None, task_kwargs: str = None):
    """
    Execute a job task
    
    This is a generic task executor that can call any registered Celery task
    """
    db = SessionLocal()
    try:
        job = db.query(Job).filter(Job.id == job_id).first()
        if not job:
            raise ValueError(f"Job {job_id} not found")
        
        # Update job status
        job.status = JobStatus.RUNNING
        job.last_run_at = datetime.utcnow()
        db.commit()
        
        # Parse task arguments
        args = json.loads(task_args) if task_args else []
        kwargs = json.loads(task_kwargs) if task_kwargs else {}
        
        # Get the actual task from Celery
        task = celery_app.tasks.get(task_name)
        if not task:
            raise ValueError(f"Task {task_name} not found")
        
        # Execute the task
        logger.info(f"Executing job {job_id}: {task_name} with args={args}, kwargs={kwargs}")
        result = task(*args, **kwargs)  
        
        return result
        
    except Exception as e:
        logger.error(f"Error executing job {job_id}: {e}")
        raise
    finally:
        db.close()


# Example task that can be scheduled
@celery_app.task(name="example_task")
def example_task(message: str = "Hello from Celery!"):
    """Example task that can be scheduled"""
    logger.info(f"Example task executed: {message}")
    return {"status": "success", "message": message}


# Task that always fails - for retry testing
@celery_app.task(name="failing_task")
def failing_task(should_fail: bool = True, fail_message: str = "Intentional failure for testing"):
    """Task that always fails - used for retry behavior testing"""
    if should_fail:
        raise Exception(fail_message)
    return {"status": "success", "message": "Task completed successfully"}

