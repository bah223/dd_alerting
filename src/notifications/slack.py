"""
Slack Notifier

Sends alerts to Slack channels.
"""

import aiohttp
from typing import Optional, Dict, Any
import structlog

from ..models import Alert

logger = structlog.get_logger(__name__)


class SlackNotifier:
    """Slack notification sender"""
    
    def __init__(self, token: str, default_channel: str = "#alerts"):
        self.token = token
        self.default_channel = default_channel
        self.api_url = "https://slack.com/api/chat.postMessage"
        self._session: Optional[aiohttp.ClientSession] = None
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create session"""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json"
                }
            )
        return self._session
    
    async def close(self) -> None:
        """Close session"""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def send_alert(
        self,
        alert: Alert,
        channel: Optional[str] = None
    ) -> bool:
        """
        Send alert to Slack.
        
        Args:
            alert: Alert to send
            channel: Target channel (defaults to default_channel)
        
        Returns:
            True if sent successfully
        """
        target_channel = channel or self.default_channel
        
        # Ensure channel starts with #
        if not target_channel.startswith("#") and not target_channel.startswith("@"):
            target_channel = f"#{target_channel}"
        
        message = alert.to_slack_message()
        
        payload = {
            "channel": target_channel,
            "blocks": message["blocks"],
            "text": alert.title  # Fallback text
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(self.api_url, json=payload) as response:
                data = await response.json()
                
                if not data.get("ok"):
                    error = data.get("error", "unknown")
                    logger.error(
                        "slack_api_error",
                        error=error,
                        channel=target_channel,
                        alert_id=alert.id[:8]
                    )
                    return False
                
                logger.info(
                    "slack_alert_sent",
                    channel=target_channel,
                    alert_id=alert.id[:8],
                    ts=data.get("ts")
                )
                
                return True
                
        except aiohttp.ClientError as e:
            logger.error("slack_client_error", error=str(e))
            return False
    
    async def send_message(
        self,
        text: str,
        channel: Optional[str] = None,
        blocks: Optional[list] = None
    ) -> bool:
        """
        Send a raw message to Slack.
        
        Args:
            text: Message text
            channel: Target channel
            blocks: Optional Block Kit blocks
        
        Returns:
            True if sent successfully
        """
        target_channel = channel or self.default_channel
        
        payload = {
            "channel": target_channel,
            "text": text
        }
        
        if blocks:
            payload["blocks"] = blocks
        
        try:
            session = await self._get_session()
            
            async with session.post(self.api_url, json=payload) as response:
                data = await response.json()
                return data.get("ok", False)
                
        except aiohttp.ClientError as e:
            logger.error("slack_client_error", error=str(e))
            return False
    
    async def send_text(self, text: str, channel: Optional[str] = None) -> bool:
        """Alias for send_message for simple text messages"""
        return await self.send_message(text, channel)
    
    async def send_thread_reply(
        self,
        text: str,
        channel: str,
        thread_ts: str
    ) -> bool:
        """
        Reply in a thread.
        
        Args:
            text: Reply text
            channel: Channel
            thread_ts: Thread timestamp
        
        Returns:
            True if sent successfully
        """
        payload = {
            "channel": channel,
            "text": text,
            "thread_ts": thread_ts
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(self.api_url, json=payload) as response:
                data = await response.json()
                return data.get("ok", False)
                
        except aiohttp.ClientError as e:
            logger.error("slack_client_error", error=str(e))
            return False
