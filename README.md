# ChronosQueue

A job scheduling and task queue management system built with FastAPI, PostgreSQL, Redis, and Celery.

## Features

- **FastAPI REST API** for job management
- **PostgreSQL** database with SQLAlchemy ORM
- **Redis + Celery** for distributed task queue
- **Cron-based scheduler** that reads job schedules from PostgreSQL
- **Retry logic** with exponential backoff (configurable max_retries, retry_count, next_run_at)
- **Docker Compose** setup for easy deployment

## Architecture

- **API Service**: FastAPI application for managing jobs via REST API
- **Worker Service**: Celery worker that processes tasks
- **Scheduler Service**: Background process that reads cron expressions and enqueues tasks
- **PostgreSQL**: Database for storing job definitions and metadata
- **Redis**: Message broker and result backend for Celery

## Quick Start

### Prerequisites

- Docker and Docker Compose

### Setup

1. Copy the environment file:
   ```bash
   cp .env.example .env
   ```

2. Start all services:
   ```bash
   docker-compose up -d
   ```

3. The API will be available at `http://localhost:8000`
   - API docs: `http://localhost:8000/docs`
   - Health check: `http://localhost:8000/health`

## API Endpoints

### Jobs

- `POST /jobs` - Create a new job
- `GET /jobs` - List all jobs
- `GET /jobs/{job_id}` - Get a specific job
- `PUT /jobs/{job_id}` - Update a job
- `DELETE /jobs/{job_id}` - Delete a job
- `POST /jobs/{job_id}/enable` - Enable a job
- `POST /jobs/{job_id}/disable` - Disable a job

### Example: Create a Job

```bash
curl -X POST "http://localhost:8000/jobs" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Daily Report",
    "description": "Generate daily report",
    "cron_expression": "0 9 * * *",
    "task_name": "example_task",
    "task_kwargs": "{\"message\": \"Daily report generated\"}",
    "max_retries": 3,
    "enabled": true
  }'
```

## Job Model

Each job has the following fields:

- `name`: Job name
- `description`: Optional description
- `cron_expression`: Cron expression (e.g., "0 9 * * *" for daily at 9 AM)
- `task_name`: Name of the Celery task to execute
- `task_args`: JSON string of positional arguments
- `task_kwargs`: JSON string of keyword arguments
- `max_retries`: Maximum number of retry attempts (default: 3)
- `retry_count`: Current retry count
- `next_run_at`: Next scheduled run time (for retries)
- `status`: Job status (pending, running, success, failed, retrying)
- `enabled`: Whether the job is enabled

## Retry Logic

When a job fails:

1. If `retry_count < max_retries`:
   - Job status is set to `retrying`
   - `retry_count` is incremented
   - `next_run_at` is set using exponential backoff: `2^retry_count` minutes
   - The scheduler will pick up the job when `next_run_at` arrives

2. If `retry_count >= max_retries`:
   - Job status is set to `failed`
   - No further retries are attempted

## Cron Expressions

The scheduler uses standard cron expressions:

- `* * * * *` - Every minute
- `0 * * * *` - Every hour
- `0 9 * * *` - Daily at 9 AM
- `0 9 * * 1` - Every Monday at 9 AM
- `*/5 * * * *` - Every 5 minutes

## Development

### Running Locally (without Docker)

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Set up environment variables in `.env`

3. Start PostgreSQL and Redis services

4. Run migrations (if using Alembic):
   ```bash
   alembic upgrade head
   ```

5. Start services:
   ```bash
   # Terminal 1: API
   uvicorn main:app --reload

   # Terminal 2: Worker
   celery -A celery_app worker --loglevel=info

   # Terminal 3: Scheduler
   python scheduler.py
   ```

## Adding Custom Tasks

To add your own Celery tasks:

1. Create tasks in `tasks.py`:
   ```python
   @celery_app.task(name="my_custom_task")
   def my_custom_task(param1: str, param2: int):
       # Your task logic here
       return {"result": "success"}
   ```

2. Create a job via API with `task_name: "my_custom_task"`

## License

MIT

