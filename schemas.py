from datetime import datetime
from typing import Optional
from pydantic import BaseModel


class JobBase(BaseModel):
    name: str
    description: Optional[str] = None
    cron_expression: str
    task_name: str
    task_args: Optional[str] = None
    task_kwargs: Optional[str] = None
    max_retries: int = 3
    enabled: bool = True


class JobCreate(JobBase):
    pass


class JobUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    cron_expression: Optional[str] = None
    task_name: Optional[str] = None
    task_args: Optional[str] = None
    task_kwargs: Optional[str] = None
    max_retries: Optional[int] = None
    enabled: Optional[bool] = None


class JobResponse(JobBase):
    id: int
    retry_count: int
    next_run_at: Optional[datetime]
    status: str
    created_at: datetime
    updated_at: datetime
    last_run_at: Optional[datetime]
    last_success_at: Optional[datetime]
    last_failure_at: Optional[datetime]
    last_error: Optional[str]

    class Config:
        from_attributes = True

