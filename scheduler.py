import logging
import time
from datetime import datetime
from croniter import croniter
from sqlalchemy.orm import Session

from database import SessionLocal
from models import Job, JobStatus
from tasks import execute_job

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def should_run_job(job: Job) -> bool:
    """Check if a job should run based on cron expression and retry logic"""
    if not job.enabled:
        return False
    
    now = datetime.utcnow()
    
    # Check if job is in retry state and next_run_at has arrived
    if job.status == JobStatus.RETRYING:
        if job.next_run_at and job.next_run_at <= now:
            return True
        return False
    
    # Check cron expression for scheduled jobs
    if job.status == JobStatus.PENDING or job.status == JobStatus.SUCCESS:
        try:
            # Use last_success_at or created_at as reference
            reference_time = job.last_success_at or job.created_at or now
            cron = croniter(job.cron_expression, reference_time)
            next_run = cron.get_next(datetime)
            prev_run = cron.get_prev(datetime)
            
            # Check if current time is between prev_run and next_run (within 1 minute window)
            # This handles the case where we're at or just past the scheduled time
            time_since_prev = (now - prev_run).total_seconds()
            time_until_next = (next_run - now).total_seconds()
            
            # Run if we're within 60 seconds of the scheduled time
            if 0 <= time_since_prev <= 60 or 0 <= time_until_next <= 60:
                return True
        except Exception as e:
            logger.error(f"Error parsing cron expression for job {job.id}: {e}")
            return False
    
    return False


def schedule_jobs():
    """Main scheduler loop that checks for jobs to run"""
    logger.info("Starting scheduler...")
    
    while True:
        try:
            db = SessionLocal()
            try:
                # Get all enabled jobs
                jobs = db.query(Job).filter(Job.enabled == True).all()
                
                for job in jobs:
                    if should_run_job(job):
                        logger.info(f"Scheduling job {job.id} ({job.name})")
                        
                        # Enqueue the job
                        execute_job.delay(
                            job_id=job.id,
                            task_name=job.task_name,
                            task_args=job.task_args,
                            task_kwargs=job.task_kwargs
                        )
                        
                        # Update job status (don't reset retry_count here - it will be reset on success)
                        if job.status == JobStatus.RETRYING:
                            # Keep retry_count for retrying jobs
                            job.status = JobStatus.PENDING
                        else:
                            # For new scheduled runs, reset retry_count
                            job.status = JobStatus.PENDING
                            job.retry_count = 0
                        db.commit()
                
            except Exception as e:
                logger.error(f"Error in scheduler loop: {e}")
                db.rollback()
            finally:
                db.close()
            
            # Sleep for 30 seconds before checking again
            time.sleep(30)
            
        except KeyboardInterrupt:
            logger.info("Scheduler stopped by user")
            break
        except Exception as e:
            logger.error(f"Unexpected error in scheduler: {e}")
            time.sleep(60)  # Wait longer on error


if __name__ == "__main__":
    schedule_jobs()

