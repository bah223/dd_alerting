"""
Telegram Notifier

Sends alerts to Telegram chats and handles incoming commands.
"""

import asyncio
import aiohttp
from typing import Optional, Callable, Dict, Any
import structlog

from ..models import Alert

logger = structlog.get_logger(__name__)


class TelegramNotifier:
    """Telegram notification sender with command handling"""
    
    def __init__(self, token: str, chat_id: str, allowed_ids: Optional[str] = None):
        self.token = token
        self.chat_id = chat_id
        self.api_base = f"https://api.telegram.org/bot{token}"
        self._session: Optional[aiohttp.ClientSession] = None
        self._last_update_id = 0
        self._command_handlers: Dict[str, Callable] = {}
        self._polling = False
        
        # Parse allowed IDs (empty = allow all)
        self._allowed_ids: set = set()
        if allowed_ids:
            for id_str in allowed_ids.split(","):
                id_str = id_str.strip()
                if id_str:
                    try:
                        self._allowed_ids.add(int(id_str))
                    except ValueError:
                        pass
        logger.info("telegram_allowed_ids", count=len(self._allowed_ids), ids=list(self._allowed_ids))
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create session"""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session
    
    async def close(self) -> None:
        """Close session"""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def send_alert(
        self,
        alert: Alert,
        chat_id: Optional[str] = None
    ) -> bool:
        """
        Send alert to Telegram.
        
        Args:
            alert: Alert to send
            chat_id: Target chat (defaults to configured chat_id)
        
        Returns:
            True if sent successfully
        """
        target_chat = chat_id or self.chat_id
        message = alert.to_telegram_message()
        
        return await self.send_message(message, target_chat, parse_mode="Markdown")
    
    async def send_text(self, text: str, chat_id: Optional[str] = None) -> bool:
        """Send a simple text message (convenience alias)"""
        return await self.send_message(text, chat_id, parse_mode="Markdown")
    
    async def send_message(
        self,
        text: str,
        chat_id: Optional[str] = None,
        parse_mode: str = "Markdown"
    ) -> bool:
        """
        Send a raw message to Telegram.
        
        Args:
            text: Message text
            chat_id: Target chat
            parse_mode: Message format (Markdown, HTML)
        
        Returns:
            True if sent successfully
        """
        target_chat = chat_id or self.chat_id
        
        url = f"{self.api_base}/sendMessage"
        
        payload = {
            "chat_id": target_chat,
            "text": text,
            "parse_mode": parse_mode,
            "disable_web_page_preview": True
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload) as response:
                data = await response.json()
                
                if not data.get("ok"):
                    error_desc = data.get("description", "unknown error")
                    logger.error(
                        "telegram_api_error",
                        error=error_desc,
                        chat_id=target_chat
                    )
                    return False
                
                logger.info(
                    "telegram_message_sent",
                    chat_id=target_chat,
                    message_id=data.get("result", {}).get("message_id")
                )
                
                return True
                
        except aiohttp.ClientError as e:
            logger.error("telegram_client_error", error=str(e))
            return False
    
    async def send_document(
        self,
        document_path: str,
        caption: Optional[str] = None,
        chat_id: Optional[str] = None
    ) -> bool:
        """
        Send a document to Telegram.
        
        Args:
            document_path: Path to document
            caption: Optional caption
            chat_id: Target chat
        
        Returns:
            True if sent successfully
        """
        target_chat = chat_id or self.chat_id
        
        url = f"{self.api_base}/sendDocument"
        
        try:
            session = await self._get_session()
            
            data = aiohttp.FormData()
            data.add_field("chat_id", target_chat)
            data.add_field(
                "document",
                open(document_path, "rb"),
                filename=document_path.split("/")[-1]
            )
            
            if caption:
                data.add_field("caption", caption)
            
            async with session.post(url, data=data) as response:
                result = await response.json()
                return result.get("ok", False)
                
        except (aiohttp.ClientError, FileNotFoundError) as e:
            logger.error("telegram_document_error", error=str(e))
            return False
    
    async def edit_message(
        self,
        message_id: int,
        text: str,
        chat_id: Optional[str] = None,
        parse_mode: str = "Markdown"
    ) -> bool:
        """
        Edit an existing message.
        
        Args:
            message_id: Message to edit
            text: New text
            chat_id: Chat containing message
            parse_mode: Message format
        
        Returns:
            True if edited successfully
        """
        target_chat = chat_id or self.chat_id
        
        url = f"{self.api_base}/editMessageText"
        
        payload = {
            "chat_id": target_chat,
            "message_id": message_id,
            "text": text,
            "parse_mode": parse_mode
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload) as response:
                data = await response.json()
                return data.get("ok", False)
                
        except aiohttp.ClientError as e:
            logger.error("telegram_edit_error", error=str(e))
            return False
    
    def register_command(self, command: str, handler: Callable) -> None:
        """
        Register a command handler.
        
        Args:
            command: Command name (without /)
            handler: Async function to call when command received
        """
        self._command_handlers[command.lower()] = handler
        logger.debug("telegram_command_registered", command=command)
    
    async def get_updates(self, timeout: int = 30) -> list:
        """
        Get updates from Telegram (long polling).
        
        Args:
            timeout: Long polling timeout
        
        Returns:
            List of updates
        """
        url = f"{self.api_base}/getUpdates"
        
        payload = {
            "offset": self._last_update_id + 1,
            "timeout": timeout,
            "allowed_updates": ["message", "channel_post"]
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=timeout + 10)) as response:
                data = await response.json()
                
                if not data.get("ok"):
                    logger.error("telegram_get_updates_error", error=data.get("description"))
                    return []
                
                updates = data.get("result", [])
                
                if updates:
                    self._last_update_id = updates[-1]["update_id"]
                
                return updates
                
        except asyncio.TimeoutError:
            return []
        except aiohttp.ClientError as e:
            logger.error("telegram_polling_error", error=str(e))
            return []
    
    def is_allowed(self, user_id: int, chat_id: int) -> bool:
        """Check if user/chat is allowed to use commands"""
        if not self._allowed_ids:
            return True  # No restrictions if list is empty
        return user_id in self._allowed_ids or chat_id in self._allowed_ids
    
    async def process_update(self, update: dict) -> None:
        """
        Process a single update.
        
        Args:
            update: Telegram update object
        """
        # Handle both regular messages and channel posts
        message = update.get("message") or update.get("channel_post", {})
        text = message.get("text", "")
        chat_id = message.get("chat", {}).get("id")
        user_id = message.get("from", {}).get("id", 0)
        
        if not text or not chat_id:
            return
        
        # Check access
        if not self.is_allowed(user_id, chat_id):
            logger.warning("telegram_access_denied", user_id=user_id, chat_id=chat_id)
            return  # Silent ignore for unauthorized users
        
        # Check for commands
        if text.startswith("/"):
            parts = text[1:].split()
            command = parts[0].lower().split("@")[0]  # Handle /command@botname
            args = parts[1:] if len(parts) > 1 else []
            
            handler = self._command_handlers.get(command)
            
            if handler:
                try:
                    await handler(chat_id, args)
                    logger.info("telegram_command_executed", command=command, chat_id=chat_id)
                except Exception as e:
                    logger.error("telegram_command_error", command=command, error=str(e))
                    await self.send_message(f"❌ Error: {str(e)[:100]}", str(chat_id))
            else:
                # Unknown command - suggest /help
                await self.send_message(
                    f"❓ Unknown command: `/{command}`\n\n"
                    f"Use /help to see available commands.",
                    str(chat_id)
                )
    
    async def start_polling(self) -> None:
        """Start polling for updates in background"""
        if self._polling:
            return
        
        self._polling = True
        logger.info("telegram_polling_started")
        
        while self._polling:
            try:
                updates = await self.get_updates(timeout=30)
                
                for update in updates:
                    await self.process_update(update)
                    
            except Exception as e:
                logger.error("telegram_polling_loop_error", error=str(e))
                await asyncio.sleep(5)  # Wait before retry
    
    def stop_polling(self) -> None:
        """Stop polling"""
        self._polling = False
        logger.info("telegram_polling_stopped")
