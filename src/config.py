"""
Configuration management using Pydantic Settings
"""

from functools import lru_cache
from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field


class Settings(BaseSettings):
    """Application settings loaded from environment variables"""
    
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )
    
    # Datadog
    dd_api_key: str = Field(..., description="Datadog API Key")
    dd_app_key: str = Field(..., description="Datadog Application Key")
    dd_site: str = Field(default="datadoghq.eu", description="Datadog site (eu/us)")
    
    # Slack
    slack_bot_token: Optional[str] = Field(default=None, description="Slack Bot Token")
    slack_channel_default: str = Field(default="#alerts", description="Default Slack channel")
    
    # Telegram
    telegram_bot_token: Optional[str] = Field(default=None, description="Telegram Bot Token")
    telegram_chat_id: Optional[str] = Field(default=None, description="Telegram Chat ID")
    telegram_allowed_ids: Optional[str] = Field(default=None, description="Comma-separated list of allowed Telegram user/chat IDs")
    
    # ClickUp
    clickup_api_token: Optional[str] = Field(default=None, description="ClickUp API Token")
    clickup_list_id: Optional[str] = Field(default=None, description="ClickUp List ID for tasks")
    
    # Database
    database_url: str = Field(
        default="sqlite+aiosqlite:///./data/alerts.db",
        description="Database connection string"
    )
    
    # Redis
    redis_url: Optional[str] = Field(default=None, description="Redis connection string")
    
    # API
    api_host: str = Field(default="0.0.0.0", description="API host")
    api_port: int = Field(default=8000, description="API port")
    api_base_url: str = Field(default="http://localhost:8000", description="External URL for API links")
    api_webhook_token: Optional[str] = Field(default=None, description="Optional shared token for webhook-like API endpoints")
    test_notification_min_interval_seconds: int = Field(
        default=300,
        description="Minimum interval between identical /test/notification messages"
    )
    
    # Polling
    poll_interval_seconds: int = Field(default=60, description="Polling interval in seconds")
    default_lookback_minutes: int = Field(default=15, description="Default lookback time")
    
    # Debug mode - sends heartbeat messages
    debug_mode: bool = Field(default=False, description="Enable debug mode with heartbeat messages")
    heartbeat_interval_seconds: int = Field(default=3600, description="Heartbeat interval (default 1 hour)")
    
    # Hourly reports
    hourly_report_enabled: bool = Field(default=True, description="Send hourly traffic summary reports")
    hourly_report_minute: int = Field(default=5, description="Minute of hour to send report (0-59)")
    
    # Conversion & Error Alerts
    conversion_alert_enabled: bool = Field(default=True, description="Enable automatic conversion alerts")
    conversion_alert_interval: int = Field(default=15, description="Check conversion every N minutes")
    conversion_critical_threshold: int = Field(default=50, description="Alert if conversion below this (%)")
    conversion_warning_threshold: int = Field(default=70, description="Warn if conversion below this (%)")
    error_spike_threshold: int = Field(default=20, description="Alert if more than N errors in check period")
    
    # Log Error Monitoring (status:error logs in Datadog)
    log_error_alert_enabled: bool = Field(default=True, description="Enable monitoring of error logs count")
    log_error_critical_threshold: int = Field(default=1000, description="Critical alert if more than N errors")
    log_error_warning_threshold: int = Field(default=100, description="Warning if more than N errors")
    log_error_check_window: str = Field(default="15m", description="Time window to count errors")
    log_error_block_ok_threshold: int = Field(default=50, description="Block OK status if more than N errors")
    
    # Logging
    log_level: str = Field(default="INFO", description="Log level")
    
    # AI Analytics
    lm_studio_url: Optional[str] = Field(
        default="http://host.docker.internal:1234/v1",
        description="LM Studio API URL (local)"
    )
    openrouter_api_key: Optional[str] = Field(
        default=None,
        description="OpenRouter API key (cloud fallback)"
    )
    openrouter_model: str = Field(
        default="mistralai/mistral-7b-instruct:free",
        description="OpenRouter model to use"
    )
    ai_prefer_local: bool = Field(
        default=True,
        description="Prefer local LM Studio over cloud"
    )
    log_retention_hours: int = Field(
        default=72,
        description="Hours to keep logs for analysis"
    )
    
    @property
    def dd_logs_endpoint(self) -> str:
        """Datadog Logs API endpoint based on site"""
        if "eu" in self.dd_site.lower():
            return "https://api.datadoghq.eu/api/v2/logs/events/search"
        return "https://api.datadoghq.com/api/v2/logs/events/search"
    
    @property
    def dd_logs_aggregate_endpoint(self) -> str:
        """Datadog Logs Aggregate API endpoint based on site"""
        if "eu" in self.dd_site.lower():
            return "https://api.datadoghq.eu/api/v2/logs/analytics/aggregate"
        return "https://api.datadoghq.com/api/v2/logs/analytics/aggregate"

    @property
    def dd_monitors_endpoint(self) -> str:
        """Datadog Monitors API endpoint based on site"""
        if "eu" in self.dd_site.lower():
            return "https://api.datadoghq.eu/api/v1/monitor"
        return "https://api.datadoghq.com/api/v1/monitor"


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance"""
    return Settings()
