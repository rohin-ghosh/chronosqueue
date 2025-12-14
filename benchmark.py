"""
Benchmarking script for ChronosQueue
Tests throughput vs concurrency and retry behavior under failure
"""
import asyncio
import json
import time
import statistics
from datetime import datetime, timedelta
from typing import List, Dict, Tuple
from dataclasses import dataclass, asdict
import httpx
import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path


@dataclass
class BenchmarkResult:
    """Result of a single benchmark run"""
    concurrency: int
    total_requests: int
    successful_requests: int
    failed_requests: int
    total_time: float
    requests_per_second: float
    avg_response_time: float
    min_response_time: float
    max_response_time: float
    p50_response_time: float
    p95_response_time: float
    p99_response_time: float
    endpoint: str
    method: str


@dataclass
class RetryTestResult:
    """Result of retry behavior test"""
    job_id: int
    max_retries: int
    retry_count: int
    retry_times: List[float]
    backoff_times: List[float]
    final_status: str
    total_time: float


class BenchmarkRunner:
    """Main benchmark runner class"""
    
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url
        self.client = None
        self.results: List[BenchmarkResult] = []
        self.retry_results: List[RetryTestResult] = []
    
    async def __aenter__(self):
        self.client = httpx.AsyncClient(timeout=60.0)
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()
    
    async def make_request(self, method: str, endpoint: str, **kwargs) -> Tuple[float, bool, int]:
        """Make a single HTTP request and return timing, success status, and status code"""
        start_time = time.time()
        try:
            response = await self.client.request(method, f"{self.base_url}{endpoint}", **kwargs)
            elapsed = time.time() - start_time
            success = 200 <= response.status_code < 300
            return elapsed, success, response.status_code
        except Exception as e:
            elapsed = time.time() - start_time
            print(f"Request failed: {e}")
            return elapsed, False, 0
    
    async def worker(self, method: str, endpoint: str, num_requests: int, 
                     request_data: Dict = None, semaphore: asyncio.Semaphore = None) -> List[float]:
        """Worker coroutine that makes multiple requests"""
        response_times = []
        for _ in range(num_requests):
            if semaphore:
                async with semaphore:
                    elapsed, success, status = await self.make_request(
                        method, endpoint, 
                        json=request_data if request_data else None
                    )
            else:
                elapsed, success, status = await self.make_request(
                    method, endpoint,
                    json=request_data if request_data else None
                )
            response_times.append(elapsed)
        return response_times
    
    async def benchmark_endpoint(self, method: str, endpoint: str, 
                                concurrency_levels: List[int], 
                                requests_per_worker: int = 10,
                                request_data: Dict = None) -> List[BenchmarkResult]:
        """Benchmark an endpoint at different concurrency levels"""
        print(f"\n{'='*60}")
        print(f"Benchmarking {method} {endpoint}")
        print(f"{'='*60}")
        
        results = []
        
        for concurrency in concurrency_levels:
            print(f"\nTesting with concurrency={concurrency}...")
            
            semaphore = asyncio.Semaphore(concurrency)
            total_requests = concurrency * requests_per_worker
            
            # Create workers
            tasks = [
                self.worker(method, endpoint, requests_per_worker, request_data, semaphore)
                for _ in range(concurrency)
            ]
            
            # Run benchmark
            start_time = time.time()
            all_response_times = await asyncio.gather(*tasks)
            total_time = time.time() - start_time
            
            # Flatten response times
            response_times = [t for sublist in all_response_times for t in sublist]
            
            # Calculate statistics
            successful = len([t for t in response_times if t > 0])
            failed = total_requests - successful
            rps = total_requests / total_time if total_time > 0 else 0
            
            if response_times:
                sorted_times = sorted(response_times)
                result = BenchmarkResult(
                    concurrency=concurrency,
                    total_requests=total_requests,
                    successful_requests=successful,
                    failed_requests=failed,
                    total_time=total_time,
                    requests_per_second=rps,
                    avg_response_time=statistics.mean(response_times),
                    min_response_time=min(response_times),
                    max_response_time=max(response_times),
                    p50_response_time=sorted_times[int(len(sorted_times) * 0.50)],
                    p95_response_time=sorted_times[int(len(sorted_times) * 0.95)],
                    p99_response_time=sorted_times[int(len(sorted_times) * 0.99)],
                    endpoint=endpoint,
                    method=method
                )
                results.append(result)
                
                print(f"  Total requests: {total_requests}")
                print(f"  Successful: {successful}, Failed: {failed}")
                print(f"  Total time: {total_time:.2f}s")
                print(f"  Requests/sec: {rps:.2f}")
                print(f"  Avg response time: {result.avg_response_time*1000:.2f}ms")
                print(f"  P95 response time: {result.p95_response_time*1000:.2f}ms")
                print(f"  P99 response time: {result.p99_response_time*1000:.2f}ms")
            else:
                print(f"  No successful requests!")
        
        return results
    
    async def test_retry_behavior(self, max_retries: int = 3, 
                                 num_jobs: int = 5) -> List[RetryTestResult]:
        """Test retry behavior by creating jobs that will fail"""
        print(f"\n{'='*60}")
        print(f"Testing Retry Behavior (max_retries={max_retries}, num_jobs={num_jobs})")
        print(f"{'='*60}")
        
        retry_results = []
        
        # Create failing jobs
        job_ids = []
        for i in range(num_jobs):
            job_data = {
                "name": f"Failing Job {i+1}",
                "description": "Job that will fail for retry testing",
                "cron_expression": "* * * * *",  # Every minute
                "task_name": "failing_task",
                "task_kwargs": json.dumps({"should_fail": True, "fail_message": f"Test failure {i+1}"}),
                "max_retries": max_retries,
                "enabled": True
            }
            
            response = await self.client.post(f"{self.base_url}/jobs", json=job_data)
            if response.status_code == 201:
                job_id = response.json()["id"]
                job_ids.append(job_id)
                print(f"Created failing job {job_id}")
        
        # Wait a bit for jobs to be picked up
        print("\nWaiting for jobs to be executed and retried...")
        await asyncio.sleep(5)
        
        # Monitor retry behavior
        max_wait_time = 300  # 5 minutes max
        check_interval = 10  # Check every 10 seconds
        start_time = time.time()
        
        while time.time() - start_time < max_wait_time:
            all_complete = True
            for job_id in job_ids:
                response = await self.client.get(f"{self.base_url}/jobs/{job_id}")
                if response.status_code == 200:
                    job = response.json()
                    status = job["status"]
                    
                    # Check if job is still retrying or has completed retries
                    if status in ["retrying", "failed"]:
                        # Job has either exhausted retries or is waiting for next retry
                        if status == "failed" and job["retry_count"] >= max_retries:
                            all_complete = True
                    elif status == "pending":
                        all_complete = False
            
            if all_complete:
                break
            
            await asyncio.sleep(check_interval)
        
        # Collect final results
        for job_id in job_ids:
            response = await self.client.get(f"{self.base_url}/jobs/{job_id}")
            if response.status_code == 200:
                job = response.json()
                
                # Get job history by checking multiple times (simplified - in production you'd track this)
                retry_times = []
                backoff_times = []
                
                # Calculate expected backoff times
                for retry_num in range(1, job["retry_count"] + 1):
                    backoff_minutes = 2 ** retry_num
                    backoff_times.append(backoff_minutes)
                
                result = RetryTestResult(
                    job_id=job_id,
                    max_retries=max_retries,
                    retry_count=job["retry_count"],
                    retry_times=retry_times,
                    backoff_times=backoff_times,
                    final_status=job["status"],
                    total_time=time.time() - start_time
                )
                retry_results.append(result)
                
                print(f"\nJob {job_id} Results:")
                print(f"  Final status: {result.final_status}")
                print(f"  Retry count: {result.retry_count}/{max_retries}")
                print(f"  Expected backoff times: {backoff_times}")
                if job.get("last_error"):
                    print(f"  Last error: {job['last_error'][:100]}")
        
        # Clean up - delete test jobs
        for job_id in job_ids:
            try:
                await self.client.delete(f"{self.base_url}/jobs/{job_id}")
            except:
                pass
        
        return retry_results
    
    def generate_report(self, output_dir: str = "benchmark_results"):
        """Generate benchmark report with charts"""
        output_path = Path(output_dir)
        output_path.mkdir(exist_ok=True)
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        # Create DataFrame from results
        if self.results:
            df = pd.DataFrame([asdict(r) for r in self.results])
            
            # Save CSV
            csv_path = output_path / f"benchmark_{timestamp}.csv"
            df.to_csv(csv_path, index=False)
            print(f"\nSaved results to {csv_path}")
            
            # Generate charts
            self._plot_throughput_vs_concurrency(df, output_path, timestamp)
            self._plot_response_time_vs_concurrency(df, output_path, timestamp)
            self._plot_percentiles(df, output_path, timestamp)
        
        # Generate retry report
        if self.retry_results:
            self._generate_retry_report(output_path, timestamp)
    
    def _plot_throughput_vs_concurrency(self, df: pd.DataFrame, output_path: Path, timestamp: str):
        """Plot throughput vs concurrency"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        for endpoint in df['endpoint'].unique():
            endpoint_df = df[df['endpoint'] == endpoint]
            ax.plot(endpoint_df['concurrency'], endpoint_df['requests_per_second'], 
                   marker='o', label=f"{endpoint}")
        
        ax.set_xlabel('Concurrency Level')
        ax.set_ylabel('Requests per Second')
        ax.set_title('Throughput vs Concurrency')
        ax.legend()
        ax.grid(True, alpha=0.3)
        
        plt.tight_layout()
        chart_path = output_path / f"throughput_vs_concurrency_{timestamp}.png"
        plt.savefig(chart_path, dpi=300)
        plt.close()
        print(f"Saved chart to {chart_path}")
    
    def _plot_response_time_vs_concurrency(self, df: pd.DataFrame, output_path: Path, timestamp: str):
        """Plot response time vs concurrency"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        for endpoint in df['endpoint'].unique():
            endpoint_df = df[df['endpoint'] == endpoint]
            ax.plot(endpoint_df['concurrency'], endpoint_df['avg_response_time'] * 1000, 
                   marker='o', label=f"{endpoint} (avg)")
            ax.plot(endpoint_df['concurrency'], endpoint_df['p95_response_time'] * 1000, 
                   marker='s', linestyle='--', label=f"{endpoint} (p95)")
        
        ax.set_xlabel('Concurrency Level')
        ax.set_ylabel('Response Time (ms)')
        ax.set_title('Response Time vs Concurrency')
        ax.legend()
        ax.grid(True, alpha=0.3)
        
        plt.tight_layout()
        chart_path = output_path / f"response_time_vs_concurrency_{timestamp}.png"
        plt.savefig(chart_path, dpi=300)
        plt.close()
        print(f"Saved chart to {chart_path}")
    
    def _plot_percentiles(self, df: pd.DataFrame, output_path: Path, timestamp: str):
        """Plot percentile response times"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        for endpoint in df['endpoint'].unique():
            endpoint_df = df[df['endpoint'] == endpoint]
            ax.plot(endpoint_df['concurrency'], endpoint_df['p50_response_time'] * 1000, 
                   marker='o', label=f"{endpoint} - P50")
            ax.plot(endpoint_df['concurrency'], endpoint_df['p95_response_time'] * 1000, 
                   marker='s', label=f"{endpoint} - P95")
            ax.plot(endpoint_df['concurrency'], endpoint_df['p99_response_time'] * 1000, 
                   marker='^', label=f"{endpoint} - P99")
        
        ax.set_xlabel('Concurrency Level')
        ax.set_ylabel('Response Time (ms)')
        ax.set_title('Response Time Percentiles vs Concurrency')
        ax.legend()
        ax.grid(True, alpha=0.3)
        
        plt.tight_layout()
        chart_path = output_path / f"percentiles_{timestamp}.png"
        plt.savefig(chart_path, dpi=300)
        plt.close()
        print(f"Saved chart to {chart_path}")
    
    def _generate_retry_report(self, output_path: Path, timestamp: str):
        """Generate retry behavior report"""
        if not self.retry_results:
            return
        
        report_lines = [
            f"Retry Behavior Test Report - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "=" * 60,
            ""
        ]
        
        for result in self.retry_results:
            report_lines.extend([
                f"Job ID: {result.job_id}",
                f"  Max Retries: {result.max_retries}",
                f"  Actual Retry Count: {result.retry_count}",
                f"  Final Status: {result.final_status}",
                f"  Expected Backoff Times (minutes): {result.backoff_times}",
                f"  Total Test Time: {result.total_time:.2f}s",
                ""
            ])
        
        # Summary statistics
        avg_retries = statistics.mean([r.retry_count for r in self.retry_results])
        report_lines.extend([
            "Summary:",
            f"  Average retry count: {avg_retries:.2f}",
            f"  Jobs tested: {len(self.retry_results)}",
            ""
        ])
        
        report_text = "\n".join(report_lines)
        report_path = output_path / f"retry_report_{timestamp}.txt"
        with open(report_path, 'w') as f:
            f.write(report_text)
        
        print(f"Saved retry report to {report_path}")


async def main():
    """Main benchmark function"""
    print("ChronosQueue Benchmark Suite")
    print("=" * 60)
    
    # Configuration
    base_url = "http://localhost:8000"
    concurrency_levels = [1, 5, 10, 20, 50, 100]
    requests_per_worker = 10
    
    async with BenchmarkRunner(base_url) as runner:
        # Test health endpoint first
        print("\nTesting API availability...")
        try:
            response = await runner.client.get(f"{base_url}/health")
            if response.status_code == 200:
                print("✓ API is available")
            else:
                print("✗ API health check failed")
                return
        except Exception as e:
            print(f"✗ Cannot connect to API: {e}")
            print(f"  Make sure the API is running at {base_url}")
            return
        
        # Benchmark job creation
        job_data = {
            "name": "Benchmark Job",
            "description": "Test job for benchmarking",
            "cron_expression": "0 * * * *",
            "task_name": "example_task",
            "task_kwargs": json.dumps({"message": "Benchmark test"}),
            "max_retries": 3,
            "enabled": False  # Disable to avoid actual execution
        }
        
        create_results = await runner.benchmark_endpoint(
            "POST", "/jobs", concurrency_levels, requests_per_worker, job_data
        )
        runner.results.extend(create_results)
        
        # Benchmark job listing
        list_results = await runner.benchmark_endpoint(
            "GET", "/jobs", concurrency_levels, requests_per_worker
        )
        runner.results.extend(list_results)
        
        # Benchmark job retrieval (need to create a job first)
        test_job_response = await runner.client.post(f"{base_url}/jobs", json=job_data)
        if test_job_response.status_code == 201:
            test_job_id = test_job_response.json()["id"]
            get_results = await runner.benchmark_endpoint(
                "GET", f"/jobs/{test_job_id}", concurrency_levels, requests_per_worker
            )
            runner.results.extend(get_results)
            
            # Clean up test job
            await runner.client.delete(f"{base_url}/jobs/{test_job_id}")
        
        # Test retry behavior
        print("\n" + "=" * 60)
        print("Starting retry behavior tests...")
        print("=" * 60)
        print("\nNote: This test creates jobs that will fail and monitors retry behavior.")
        print("Make sure the scheduler and worker are running for this test to work properly.")
        
        retry_results = await runner.test_retry_behavior(max_retries=3, num_jobs=3)
        runner.retry_results.extend(retry_results)
        
        # Generate report
        print("\n" + "=" * 60)
        print("Generating benchmark report...")
        print("=" * 60)
        runner.generate_report()
        
        print("\n✓ Benchmark complete!")


if __name__ == "__main__":
    asyncio.run(main())


