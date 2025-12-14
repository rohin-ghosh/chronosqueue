# Benchmarking Guide

This document describes how to benchmark ChronosQueue to measure throughput, concurrency, and retry behavior.

## Overview

The benchmark suite tests:
1. **Throughput vs Concurrency**: Measures how many requests per second the API can handle at different concurrency levels
2. **Retry Behavior**: Tests the retry mechanism with exponential backoff when jobs fail

## Prerequisites

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Ensure all services are running:
   - FastAPI server (main.py)
   - Celery worker
   - Scheduler (scheduler.py)
   - PostgreSQL database
   - Redis broker

## Running Benchmarks

### Basic Benchmark Run

```bash
python benchmark.py
```

This will:
- Test job creation (POST /jobs) at concurrency levels: 1, 5, 10, 20, 50, 100
- Test job listing (GET /jobs) at the same concurrency levels
- Test job retrieval (GET /jobs/{id}) at the same concurrency levels
- Test retry behavior with failing jobs
- Generate reports and charts in `benchmark_results/` directory

### Customizing Benchmark Parameters

Edit `benchmark.py` to customize:

```python
# In the main() function:
concurrency_levels = [1, 5, 10, 20, 50, 100]  # Adjust concurrency levels
requests_per_worker = 10  # Requests per worker thread
```

## Understanding Results

### Output Files

After running benchmarks, you'll find in `benchmark_results/`:

1. **CSV File** (`benchmark_YYYYMMDD_HHMMSS.csv`): Raw data with all metrics
2. **Charts**:
   - `throughput_vs_concurrency_*.png`: Requests per second vs concurrency
   - `response_time_vs_concurrency_*.png`: Average and P95 response times
   - `percentiles_*.png`: P50, P95, P99 response time percentiles
3. **Retry Report** (`retry_report_*.txt`): Detailed retry behavior analysis

### Key Metrics

- **Requests per Second (RPS)**: Throughput metric showing how many requests the system can handle
- **Response Time**: Time taken to process a request
  - **Average**: Mean response time
  - **P50**: Median response time (50th percentile)
  - **P95**: 95th percentile response time
  - **P99**: 99th percentile response time
- **Concurrency**: Number of simultaneous requests

### Interpreting Results

1. **Throughput vs Concurrency**:
   - Initially, throughput should increase with concurrency
   - At some point, throughput may plateau or decrease (system saturation)
   - Look for the "sweet spot" where throughput is maximized

2. **Response Time vs Concurrency**:
   - Response time typically increases with concurrency
   - P95 and P99 show tail latency (worst-case scenarios)
   - Large gaps between average and P99 indicate inconsistent performance

3. **Retry Behavior**:
   - Verify that retries follow exponential backoff (2^retry_count minutes)
   - Check that jobs fail after max_retries is reached
   - Monitor that retry_count increments correctly

## Retry Behavior Testing

The retry test:
1. Creates jobs with `failing_task` that always fail
2. Monitors job status as retries occur
3. Verifies exponential backoff timing
4. Confirms jobs eventually fail after max_retries

**Note**: For retry tests to work properly, ensure:
- The scheduler is running (to pick up retry jobs)
- The Celery worker is running (to execute tasks)
- Jobs are enabled and have appropriate cron expressions

## Example Output

```
ChronosQueue Benchmark Suite
============================================================

Testing API availability...
✓ API is available

============================================================
Benchmarking POST /jobs
============================================================

Testing with concurrency=1...
  Total requests: 10
  Successful: 10, Failed: 0
  Total time: 2.34s
  Requests/sec: 4.27
  Avg response time: 234.12ms
  P95 response time: 245.67ms
  P99 response time: 250.12ms

Testing with concurrency=5...
  ...
```

## Troubleshooting

### API Connection Errors

If you see connection errors:
- Verify the API is running: `curl http://localhost:8000/health`
- Check the `base_url` in `benchmark.py` matches your API URL

### Retry Tests Not Working

If retry tests don't show retries:
- Ensure scheduler is running: `python scheduler.py`
- Ensure Celery worker is running: `celery -A celery_app worker --loglevel=info`
- Check that jobs are enabled and cron expressions are valid
- Increase wait times in `test_retry_behavior()` if needed

### Low Throughput

If throughput is unexpectedly low:
- Check database connection pool settings
- Verify Redis/Celery broker performance
- Monitor system resources (CPU, memory, I/O)
- Check for database locks or connection issues

## Advanced Usage

### Testing Specific Endpoints

Modify the `main()` function to test only specific endpoints:

```python
# Only test job creation
create_results = await runner.benchmark_endpoint(
    "POST", "/jobs", concurrency_levels, requests_per_worker, job_data
)
runner.results.extend(create_results)
```

### Custom Request Data

Modify the `job_data` dictionary to test different job configurations:

```python
job_data = {
    "name": "Custom Benchmark Job",
    "cron_expression": "*/5 * * * *",  # Every 5 minutes
    "task_name": "example_task",
    # ... other fields
}
```

## Performance Tuning

Based on benchmark results, consider:

1. **Database Optimization**:
   - Add indexes on frequently queried columns
   - Tune connection pool size
   - Use connection pooling effectively

2. **Celery Configuration**:
   - Adjust worker concurrency: `celery -A celery_app worker --concurrency=4`
   - Tune task time limits
   - Configure result backend appropriately

3. **API Optimization**:
   - Use async database operations
   - Implement response caching where appropriate
   - Optimize database queries

4. **Infrastructure**:
   - Scale horizontally (multiple workers)
   - Use faster storage (SSD for database)
   - Optimize network latency


