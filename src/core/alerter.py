"""
Alerter

Sends alerts via multiple notification channels.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
import structlog

from ..models import Alert
from ..config import get_settings
from ..notifications import SlackNotifier, TelegramNotifier, ClickUpNotifier

logger = structlog.get_logger(__name__)


class Alerter:
    """Manages alert notifications across channels"""
    
    def __init__(self):
        settings = get_settings()
        
        # Initialize notifiers
        self.slack: Optional[SlackNotifier] = None
        self.telegram: Optional[TelegramNotifier] = None
        self.clickup: Optional[ClickUpNotifier] = None
        
        # Slack
        if settings.slack_bot_token:
            token = settings.slack_bot_token.strip()
            # Detect obvious placeholder tokens and skip initialization
            if token.lower().startswith("xoxb-your") or "your-slack" in token.lower():
                logger.warning(
                    "slack_token_placeholder_detected",
                    hint="SLACK_BOT_TOKEN looks like a placeholder; skipping Slack initialization"
                )
                self.slack = None
            else:
                self.slack = SlackNotifier(
                    token=token,
                    default_channel=settings.slack_channel_default
                )
                logger.info("slack_notifier_initialized")
        
        # Telegram
        if settings.telegram_bot_token and settings.telegram_chat_id:
            self.telegram = TelegramNotifier(
                token=settings.telegram_bot_token,
                chat_id=settings.telegram_chat_id,
                allowed_ids=settings.telegram_allowed_ids
            )
            logger.info("telegram_notifier_initialized")
        
        # ClickUp
        if settings.clickup_api_token and settings.clickup_list_id:
            self.clickup = ClickUpNotifier(
                token=settings.clickup_api_token,
                list_id=settings.clickup_list_id
            )
            logger.info("clickup_notifier_initialized")
        # Prevent noisy repeated startup messages
        self._last_startup_sent: Optional[datetime] = None
        self._startup_cooldown_seconds: int = 60 * 60  # 1 hour
    
    async def send_alert(
        self,
        alert: Alert,
        channels: Optional[List[str]] = None
    ) -> Dict[str, bool]:
        """
        Send alert to specified channels.
        
        Args:
            alert: Alert to send
            channels: List of channel identifiers (e.g., ['slack', 'telegram', '@slack-#channel'])
        
        Returns:
            Dict mapping channel to success status
        """
        results = {}
        
        if not channels:
            # Default: try all configured channels
            channels = []
            if self.slack:
                channels.append("slack")
            if self.telegram:
                channels.append("telegram")
        
        tasks = []
        channel_names = []
        
        for channel in channels:
            channel_lower = channel.lower()
            
            # Slack
            if channel_lower == "slack" or channel_lower.startswith("@slack-"):
                if self.slack:
                    # Extract channel name if specified (e.g., "@slack-#alerts")
                    slack_channel = None
                    if channel_lower.startswith("@slack-"):
                        slack_channel = channel[7:]  # Remove "@slack-"
                    
                    tasks.append(self._send_slack(alert, slack_channel))
                    channel_names.append(channel)
            
            # Telegram
            elif channel_lower == "telegram" or channel_lower.startswith("@telegram"):
                if self.telegram:
                    tasks.append(self._send_telegram(alert))
                    channel_names.append(channel)
            
            # ClickUp
            elif channel_lower == "clickup" or channel_lower.startswith("@clickup"):
                if self.clickup:
                    tasks.append(self._send_clickup(alert))
                    channel_names.append(channel)
        
        if tasks:
            task_results = await asyncio.gather(*tasks, return_exceptions=True)
            
            for channel_name, result in zip(channel_names, task_results):
                if isinstance(result, Exception):
                    logger.error("notification_failed", channel=channel_name, error=str(result))
                    results[channel_name] = False
                else:
                    results[channel_name] = result
                    if result:
                        alert.notifications_sent.append(channel_name)
        
        logger.info(
            "alert_notifications_sent",
            alert_id=alert.id[:8],
            channels=list(results.keys()),
            success_count=sum(1 for v in results.values() if v)
        )
        
        return results
    
    async def _send_slack(self, alert: Alert, channel: Optional[str] = None) -> bool:
        """Send to Slack"""
        if not self.slack:
            return False
        
        try:
            return await self.slack.send_alert(alert, channel)
        except Exception as e:
            logger.error("slack_send_error", error=str(e))
            return False
    
    async def _send_telegram(self, alert: Alert) -> bool:
        """Send to Telegram"""
        if not self.telegram:
            return False
        
        try:
            return await self.telegram.send_alert(alert)
        except Exception as e:
            logger.error("telegram_send_error", error=str(e))
            return False
    
    async def _send_clickup(self, alert: Alert) -> bool:
        """Send to ClickUp"""
        if not self.clickup:
            return False
        
        try:
            return await self.clickup.create_task(alert)
        except Exception as e:
            logger.error("clickup_send_error", error=str(e))
            return False
    
    async def send_batch(
        self,
        alerts: List[Alert],
        channels: Optional[List[str]] = None
    ) -> Dict[str, Dict[str, bool]]:
        """
        Send multiple alerts.
        
        Args:
            alerts: List of alerts
            channels: Channels to send to
        
        Returns:
            Dict mapping alert ID to channel results
        """
        results = {}
        
        for alert in alerts:
            alert_channels = channels
            
            # Use alert-specific channels if available in metadata
            if not alert_channels and alert.metadata.get("notify"):
                alert_channels = alert.metadata["notify"]
            
            results[alert.id] = await self.send_alert(alert, alert_channels)
        
        return results
    
    async def close(self) -> None:
        """Close all notifier connections"""
        if self.slack:
            await self.slack.close()
        if self.telegram:
            await self.telegram.close()
        if self.clickup:
            await self.clickup.close()
    
    def get_available_channels(self) -> List[str]:
        """Get list of available notification channels"""
        channels = []
        if self.slack:
            channels.append("slack")
        if self.telegram:
            channels.append("telegram")
        if self.clickup:
            channels.append("clickup")
        return channels
    
    async def send_startup_notification(self, datadog_status: str = "OK", custom_message: Optional[str] = None, force: bool = False) -> Dict[str, bool]:
        """
        Send startup notification to ALL channels.
        
        Args:
            datadog_status: Datadog API connectivity status
        
        Returns:
            Dict mapping channel to success status
        """
        settings = get_settings()
        now_dt = datetime.now()

        # Skip sending if we sent a startup notification recently
        # Allow caller to force sending (useful on service restart)
        if not force and self._last_startup_sent is not None:
            elapsed = (now_dt - self._last_startup_sent).total_seconds()
            if elapsed < self._startup_cooldown_seconds:
                logger.info("startup_notification_skipped", seconds_since_last=elapsed)
                return {}

        now = now_dt.strftime("%Y-%m-%d %H:%M:%S")

        # If caller provided a custom startup message (rich format), use it.
        if custom_message is not None:
            message = custom_message
        else:
            message = (
                f"🚀 **DD Alerting Service Started**\n\n"
                f"⏰ Time: {now}\n"
                f"📡 Datadog API: {datadog_status}\n"
                f"⏱️ Poll interval: {settings.poll_interval_seconds}s\n"
                f"🔧 Debug mode: {'ON' if settings.debug_mode else 'OFF'}\n"
                f"💓 Heartbeat: every {settings.heartbeat_interval_seconds}s\n\n"
                f"Configured channels: {', '.join(self.get_available_channels()) or 'none'}"
            )
        
        results = {}
        tasks = []
        channel_names = []
        
        if self.slack:
            tasks.append(self.slack.send_text(message))
            channel_names.append("slack")
        
        if self.telegram:
            tasks.append(self.telegram.send_text(message))
            channel_names.append("telegram")
        
        # ClickUp - create a task for startup tracking (optional)
        # Skipping ClickUp for startup - too noisy
        
        if tasks:
            task_results = await asyncio.gather(*tasks, return_exceptions=True)
            for channel_name, result in zip(channel_names, task_results):
                if isinstance(result, Exception):
                    logger.error("startup_notification_failed", channel=channel_name, error=str(result))
                    results[channel_name] = False
                else:
                    results[channel_name] = bool(result)
        
        logger.info("startup_notification_sent", results=results)

        # Record last sent timestamp
        self._last_startup_sent = now_dt

        return results
    
    async def send_heartbeat(
        self,
        last_log: Optional[Dict[str, Any]] = None,
        stats: Optional[Dict[str, Any]] = None
    ) -> Dict[str, bool]:
        """
        Send heartbeat message to all channels.
        
        Args:
            last_log: Last log entry from Datadog (optional)
            stats: Current stats (alerts count, rules evaluated, etc.)
        
        Returns:
            Dict mapping channel to success status
        """
        settings = get_settings()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        # Build heartbeat message
        lines = [
            f"💓 **Heartbeat** - Service OK",
            f"⏰ {now}",
            ""
        ]
        
        if stats:
            lines.append("📊 **Stats:**")
            if "rules_evaluated" in stats:
                lines.append(f"  • Rules evaluated: {stats['rules_evaluated']}")
            if "alerts_last_hour" in stats:
                lines.append(f"  • Alerts (last hour): {stats['alerts_last_hour']}")
            if "logs_checked" in stats:
                lines.append(f"  • Logs checked: {stats['logs_checked']}")
            lines.append("")
        
        if last_log:
            lines.append("📝 **Last Log:**")
            if "service" in last_log:
                lines.append(f"  • Service: `{last_log.get('service', 'unknown')}`")
            if "status" in last_log:
                lines.append(f"  • Status: {last_log.get('status', 'unknown')}")
            if "timestamp" in last_log:
                lines.append(f"  • Time: {last_log.get('timestamp', '-')}")
            if "message" in last_log:
                msg = str(last_log.get("message", ""))[:200]
                if len(str(last_log.get("message", ""))) > 200:
                    msg += "..."
                lines.append(f"  • Message: {msg}")
            lines.append("")
        
        lines.append(f"_Next heartbeat in {settings.heartbeat_interval_seconds}s_")
        
        message = "\n".join(lines)
        
        results = {}
        tasks = []
        channel_names = []
        
        if self.slack:
            tasks.append(self.slack.send_text(message))
            channel_names.append("slack")
        
        if self.telegram:
            tasks.append(self.telegram.send_text(message))
            channel_names.append("telegram")
        
        if tasks:
            task_results = await asyncio.gather(*tasks, return_exceptions=True)
            for channel_name, result in zip(channel_names, task_results):
                if isinstance(result, Exception):
                    logger.error("heartbeat_failed", channel=channel_name, error=str(result))
                    results[channel_name] = False
                else:
                    results[channel_name] = bool(result)
        
        logger.debug("heartbeat_sent", results=results)
        return results
