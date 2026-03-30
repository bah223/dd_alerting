"""
Merchant model
"""

from enum import Enum
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field


class MerchantPriority(str, Enum):
    """Merchant priority levels"""
    CRITICAL = "critical"  # VIP, immediate response
    HIGH = "high"          # Important, fast response
    NORMAL = "normal"      # Standard SLA
    LOW = "low"            # Best effort


class MerchantAlertConfig(BaseModel):
    """Alert configuration for a merchant"""
    
    type: str = Field(..., description="Alert type (no_traffic, traffic_change, error_spike, etc)")
    enabled: bool = Field(default=True)
    
    # Standard timeframe override
    timeframe: Optional[str] = None
    
    # Time-based thresholds (MSK timezone)
    # Day: 09:00-21:00 MSK, Night: 21:00-09:00 MSK
    day_timeframe: Optional[str] = Field(default=None, description="Timeframe for day hours (09:00-21:00 MSK)")
    night_timeframe: Optional[str] = Field(default=None, description="Timeframe for night hours (21:00-09:00 MSK)")
    
    # Traffic change settings (for type: traffic_change)
    change_percent: Optional[int] = Field(default=30, description="Percent change to trigger alert (30 = 30%)")
    direction: Optional[str] = Field(default="drop", description="drop, spike, or both")
    compare_window: Optional[str] = Field(default="1h", description="Time window to compare (1h = last hour vs previous hour)")
    active_hours_start: Optional[int] = Field(default=10, description="Start hour (MSK) when alert is active")
    active_hours_end: Optional[int] = Field(default=22, description="End hour (MSK) when alert is active")
    
    # Other overrides
    threshold: Optional[int] = None
    notify: Optional[List[str]] = None
    severity: Optional[str] = None
    
    # Custom
    custom_query: Optional[str] = None
    error_patterns: Optional[List[str]] = None
    
    def get_current_timeframe(self) -> str:
        """Get timeframe based on current MSK time"""
        from datetime import datetime, timezone, timedelta
        
        # MSK = UTC+3
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        hour = now_msk.hour
        
        # Day: 09:00-21:00 MSK (9am to 9pm)
        is_day = 9 <= hour < 21
        
        if is_day and self.day_timeframe:
            return self.day_timeframe
        elif not is_day and self.night_timeframe:
            return self.night_timeframe
        elif self.timeframe:
            return self.timeframe
        else:
            # Default fallback
            return "5m" if is_day else "10m"
    
    def is_active_now(self) -> bool:
        """Check if alert is active at current MSK time"""
        from datetime import datetime, timezone, timedelta
        
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        hour = now_msk.hour
        
        start = self.active_hours_start or 0
        end = self.active_hours_end or 24
        
        return start <= hour < end


class Merchant(BaseModel):
    """Merchant configuration"""
    
    sa_id: Optional[str] = Field(default=None, description="Settlement Account ID")
    service_name: Optional[str] = Field(default=None, description="Datadog service name")
    name: str = Field(..., description="Merchant display name")
    
    # Classification
    priority: MerchantPriority = Field(default=MerchantPriority.NORMAL)
    group: Optional[str] = Field(default=None, description="Merchant group")
    
    # Status
    enabled: bool = Field(default=True, description="Is merchant monitoring enabled")
    
    # Alerts
    alerts: List[MerchantAlertConfig] = Field(default_factory=list)
    
    # Default notifications
    notify_default: List[str] = Field(default_factory=list)
    
    # Metadata
    tags: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    # Contact
    contact_email: Optional[str] = None
    contact_slack: Optional[str] = None
    # How often to run full checks for this merchant (e.g. "30m", "1h")
    check_interval: Optional[str] = None
    
    def get_alert_config(self, alert_type: str) -> Optional[MerchantAlertConfig]:
        """Get alert configuration by type"""
        for alert in self.alerts:
            if alert.type == alert_type and alert.enabled:
                return alert
        return None
    
    def get_notify_channels(self, alert_type: str) -> List[str]:
        """Get notification channels for alert type"""
        alert_config = self.get_alert_config(alert_type)
        
        if alert_config and alert_config.notify:
            return alert_config.notify
        
        return self.notify_default
    
    def get_severity(self, alert_type: str) -> str:
        """Get severity for alert type"""
        # Critical merchants always get higher severity
        if self.priority == MerchantPriority.CRITICAL:
            return "critical"
        
        alert_config = self.get_alert_config(alert_type)
        if alert_config and alert_config.severity:
            return alert_config.severity
        
        # Default based on priority
        priority_severity = {
            MerchantPriority.CRITICAL: "critical",
            MerchantPriority.HIGH: "warning",
            MerchantPriority.NORMAL: "warning",
            MerchantPriority.LOW: "info"
        }
        
        return priority_severity.get(self.priority, "warning")
    
    def get_query(self) -> str:
        """Get Datadog query for this merchant"""
        if self.service_name:
            return f'service:{self.service_name}'
        elif self.sa_id:
            return f'*{self.sa_id}*'
        else:
            raise ValueError(f"Merchant {self.name} has no sa_id or service_name")
    
    def get_identifier(self) -> str:
        """Get primary identifier for this merchant"""
        return self.sa_id or self.service_name or self.name
