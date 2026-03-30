"""
Alert model
"""

from datetime import datetime
from enum import Enum
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field
import uuid


class AlertStatus(str, Enum):
    """Alert status"""
    ACTIVE = "active"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"
    SUPPRESSED = "suppressed"


class AlertSeverity(str, Enum):
    """Alert severity levels"""
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class Alert(BaseModel):
    """Alert model"""
    
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    
    # Core
    rule_id: str = Field(..., description="ID of the rule that triggered this alert")
    rule_type: str = Field(..., description="Type of rule (no_traffic, error_spike, etc)")
    
    # Target
    sa_id: Optional[str] = Field(default=None, description="Settlement Account ID")
    merchant_name: Optional[str] = Field(default=None, description="Merchant name")
    service: Optional[str] = Field(default=None, description="Service name")
    
    # Alert info
    severity: AlertSeverity = Field(default=AlertSeverity.WARNING)
    status: AlertStatus = Field(default=AlertStatus.ACTIVE)
    title: str = Field(..., description="Alert title")
    message: str = Field(..., description="Alert message")
    
    # Context
    query: Optional[str] = Field(default=None, description="Datadog query that triggered alert")
    log_count: Optional[int] = Field(default=None, description="Number of logs found")
    sample_logs: Optional[List[Dict[str, Any]]] = Field(default=None, description="Sample logs")
    
    # Metadata
    tags: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    # Timestamps
    triggered_at: datetime = Field(default_factory=datetime.utcnow)
    acknowledged_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    
    # Notifications
    notifications_sent: List[str] = Field(default_factory=list, description="List of channels notified")
    
    def acknowledge(self, by: str = "system") -> None:
        """Mark alert as acknowledged"""
        self.status = AlertStatus.ACKNOWLEDGED
        self.acknowledged_at = datetime.utcnow()
        self.metadata["acknowledged_by"] = by
    
    def resolve(self, by: str = "system") -> None:
        """Mark alert as resolved"""
        self.status = AlertStatus.RESOLVED
        self.resolved_at = datetime.utcnow()
        self.metadata["resolved_by"] = by
    
    def to_slack_message(self) -> Dict[str, Any]:
        """Format alert for Slack"""
        severity_emoji = {
            AlertSeverity.CRITICAL: "🔴",
            AlertSeverity.WARNING: "🟡",
            AlertSeverity.INFO: "🔵"
        }
        
        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"{severity_emoji[self.severity]} {self.title}",
                    "emoji": True
                }
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": self.message
                }
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Severity:*\n{self.severity.value}"},
                    {"type": "mrkdwn", "text": f"*Status:*\n{self.status.value}"},
                ]
            }
        ]
        
        if self.sa_id:
            id_label = "Service" if self.service else "SA ID"
            name_label = "Provider" if self.service else "Merchant"
            blocks.append({
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*{id_label}:*\n`{self.sa_id}`"},
                    {"type": "mrkdwn", "text": f"*{name_label}:*\n{self.merchant_name or 'N/A'}"},
                ]
            })
        
        if self.query:
            blocks.append({
                "type": "section",
                "text": {
                    "type": "mrkdwn", 
                    "text": f"*Query:*\n```{self.query}```"
                }
            })
        
        blocks.append({
            "type": "context",
            "elements": [
                {"type": "mrkdwn", "text": f"Alert ID: `{self.id[:8]}` | Triggered: {self.triggered_at.strftime('%Y-%m-%d %H:%M:%S UTC')}"}
            ]
        })
        
        return {"blocks": blocks}
    
    def to_telegram_message(self) -> str:
        """Format alert for Telegram"""
        severity_emoji = {
            AlertSeverity.CRITICAL: "🔴",
            AlertSeverity.WARNING: "🟡", 
            AlertSeverity.INFO: "🔵"
        }
        
        lines = [
            f"{severity_emoji[self.severity]} *{self.title}*",
            "",
            self.message,
            "",
            f"*Severity:* {self.severity.value}",
            f"*Status:* {self.status.value}",
        ]
        
        if self.sa_id:
            if self.service:
                lines.append(f"*Service:* `{self.sa_id}`")
            else:
                lines.append(f"*SA ID:* `{self.sa_id}`")
        if self.merchant_name:
            if self.service:
                lines.append(f"*Provider:* {self.merchant_name}")
            else:
                lines.append(f"*Merchant:* {self.merchant_name}")
        
        lines.extend([
            "",
            f"_Alert ID: {self.id[:8]}_",
            f"_Triggered: {self.triggered_at.strftime('%Y-%m-%d %H:%M:%S UTC')}_"
        ])
        
        return "\n".join(lines)
    
    def to_clickup_task(self) -> Dict[str, Any]:
        """Format alert for ClickUp task creation"""
        priority_map = {
            AlertSeverity.CRITICAL: 1,  # Urgent
            AlertSeverity.WARNING: 2,   # High
            AlertSeverity.INFO: 3       # Normal
        }
        
        id_label = "Service" if self.service else "SA ID"
        name_label = "Provider" if self.service else "Merchant"
        id_value = self.service or self.sa_id or 'N/A'
        name_value = self.merchant_name or 'N/A'

        description = f"""
## Alert Details

{self.message}

### Information
- **Alert ID:** {self.id}
- **Rule Type:** {self.rule_type}
- **Severity:** {self.severity.value}
- **Triggered At:** {self.triggered_at.strftime('%Y-%m-%d %H:%M:%S UTC')}

### Target
    - **{id_label}:** {id_value}
    - **{name_label}:** {name_value}

### Query
```
{self.query or 'N/A'}
```

### Tags
{', '.join(self.tags) if self.tags else 'None'}
"""
        
        return {
            "name": f"[ALERT] {self.title}",
            "description": description.strip(),
            "priority": priority_map.get(self.severity, 3),
            "tags": self.tags,
            "status": "to do"
        }
