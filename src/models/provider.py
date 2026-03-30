"""
Provider model - Payment partners monitoring
"""

from enum import Enum
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field


class ProviderPriority(str, Enum):
    """Provider priority levels"""
    CRITICAL = "critical"  # Main providers (Moneta, Sber, PK) - check every 5m
    NORMAL = "normal"      # Standard providers
    LOW = "low"            # Rare traffic (Uzum) - check every 30m


class ProviderAlertConfig(BaseModel):
    """Alert configuration for a provider"""
    
    type: str = Field(..., description="Alert type (no_traffic, traffic_change)")
    enabled: bool = Field(default=True)
    
    # Timeframe for no_traffic alert
    timeframe: Optional[str] = Field(default="5m", description="Time window to check")
    
    # Traffic change settings
    change_percent: Optional[int] = Field(default=30, description="Percent change to trigger alert")
    direction: Optional[str] = Field(default="both", description="drop, spike, or both")
    compare_window: Optional[str] = Field(default="1h", description="Time window to compare")
    
    # Notification
    notify: Optional[List[str]] = None
    severity: Optional[str] = Field(default="warning")


class Provider(BaseModel):
    """
    Provider configuration for payment partner monitoring.
    
    Providers are identified by service_name in Datadog logs.
    Example: partner-moneta-adapter, partner-sber-adapter
    """
    
    service_name: str = Field(..., description="Datadog service name (e.g., partner-moneta-adapter)")
    name: str = Field(..., description="Display name (e.g., Moneta)")
    priority: ProviderPriority = Field(default=ProviderPriority.NORMAL)
    enabled: bool = Field(default=True)
    
    # Alert configurations
    alerts: List[ProviderAlertConfig] = Field(default_factory=list)
    
    # Tags for filtering
    tags: List[str] = Field(default_factory=list)
    
    # Metadata for additional info
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    def get_query(self) -> str:
        """Get Datadog query for this provider"""
        return f"service:{self.service_name}"

    def get_alert_config(self, alert_type: str) -> Optional[ProviderAlertConfig]:
        """Get alert configuration by type."""
        for alert in self.alerts:
            if alert.type == alert_type and alert.enabled:
                return alert
        return None

    def has_alert_type(self, alert_type: str) -> bool:
        """Check whether provider has an enabled alert of the given type."""
        return self.get_alert_config(alert_type) is not None
    
    def get_no_traffic_timeframe(self) -> str:
        """Get timeframe for no_traffic alerts"""
        for alert in self.alerts:
            if alert.type == "no_traffic" and alert.enabled:
                return alert.timeframe or "5m"
        return "5m"
    
    def get_traffic_change_percent(self) -> Optional[int]:
        """Get traffic change threshold"""
        for alert in self.alerts:
            if alert.type == "traffic_change" and alert.enabled:
                return alert.change_percent
        return None

    def get_traffic_appeared_timeframe(self) -> Optional[str]:
        """Get timeframe for traffic-appeared alerts."""
        alert = self.get_alert_config("traffic_appeared")
        if alert:
            return alert.timeframe or "30m"
        return None
