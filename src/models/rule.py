"""
Rule configuration model
"""

from enum import Enum
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field


class RuleType(str, Enum):
    """Types of alerting rules"""
    NO_TRAFFIC = "no_traffic"
    ERROR_SPIKE = "error_spike"
    SPECIFIC_ERROR = "specific_error"
    LOW_SUCCESS_RATE = "low_success_rate"
    LATENCY = "latency"
    CUSTOM_QUERY = "custom_query"


class RuleConfig(BaseModel):
    """Configuration for an alerting rule"""
    
    id: Optional[str] = Field(default=None, description="Unique rule ID")
    name: str = Field(..., description="Rule name")
    type: RuleType = Field(..., description="Rule type")
    enabled: bool = Field(default=True, description="Is rule enabled")
    
    # Target
    sa_id: Optional[str] = Field(default=None, description="Target SA ID (if specific)")
    service: Optional[str] = Field(default=None, description="Target service")
    
    # Query
    query: Optional[str] = Field(default=None, description="Custom Datadog query")
    query_template: Optional[str] = Field(default=None, description="Query template with placeholders")
    
    # Thresholds
    threshold: Optional[int] = Field(default=None, description="Threshold value")
    threshold_warning: Optional[int] = Field(default=None, description="Warning threshold")
    timeframe: str = Field(default="15m", description="Timeframe for evaluation (5m, 15m, 30m, 1h)")
    
    # Error patterns (for specific_error rule)
    error_patterns: Optional[List[str]] = Field(default=None, description="Error patterns to match")
    
    # Notifications
    notify: List[str] = Field(default_factory=list, description="Notification channels")
    notify_on_resolve: bool = Field(default=True, description="Notify when resolved")
    
    # Rate limiting
    cooldown_minutes: int = Field(default=15, description="Cooldown between alerts")
    max_alerts_per_hour: int = Field(default=4, description="Max alerts per hour")
    
    # Metadata
    tags: List[str] = Field(default_factory=list)
    description: Optional[str] = None
    severity: str = Field(default="warning", description="critical, warning, info")
    
    def get_query(self, sa_id: Optional[str] = None) -> str:
        """Get the actual query, substituting placeholders if needed"""
        if self.query:
            return self.query
        
        target_sa = sa_id or self.sa_id
        
        if self.query_template and target_sa:
            return self.query_template.replace("{sa_id}", target_sa)
        
        # Default queries by type
        if self.type == RuleType.NO_TRAFFIC:
            if target_sa:
                return f'*{target_sa}*'
            return '*'
        
        if self.type == RuleType.ERROR_SPIKE:
            base = "status:error"
            if target_sa:
                base = f'*{target_sa}* ({base})'
            return base
        
        if self.type == RuleType.SPECIFIC_ERROR and self.error_patterns:
            patterns = " OR ".join(f'"{p}"' for p in self.error_patterns)
            if target_sa:
                return f'*{target_sa}* ({patterns})'
            return patterns
        
        return '*'
    
    def get_timeframe_seconds(self) -> int:
        """Convert timeframe string to seconds"""
        unit = self.timeframe[-1]
        value = int(self.timeframe[:-1])
        
        if unit == 'm':
            return value * 60
        if unit == 'h':
            return value * 3600
        
        return value * 60  # default to minutes
