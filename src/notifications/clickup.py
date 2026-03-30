"""
ClickUp Notifier

Creates tasks in ClickUp for alerts.
"""

import aiohttp
from typing import Optional, Dict, Any, List
import structlog

from ..models import Alert

logger = structlog.get_logger(__name__)


class ClickUpNotifier:
    """ClickUp task creator for alerts"""
    
    def __init__(self, token: str, list_id: str):
        self.token = token
        self.list_id = list_id
        self.api_base = "https://api.clickup.com/api/v2"
        self._session: Optional[aiohttp.ClientSession] = None
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create session"""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={
                    "Authorization": self.token,
                    "Content-Type": "application/json"
                }
            )
        return self._session
    
    async def close(self) -> None:
        """Close session"""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def create_task(
        self,
        alert: Alert,
        list_id: Optional[str] = None,
        assignees: Optional[List[int]] = None
    ) -> bool:
        """
        Create a ClickUp task for an alert.
        
        Args:
            alert: Alert to create task for
            list_id: Target list (defaults to configured list_id)
            assignees: Optional list of assignee user IDs
        
        Returns:
            True if created successfully
        """
        target_list = list_id or self.list_id
        task_data = alert.to_clickup_task()
        
        url = f"{self.api_base}/list/{target_list}/task"
        
        payload = {
            "name": task_data["name"],
            "description": task_data["description"],
            "priority": task_data["priority"],
            "tags": task_data.get("tags", []),
            "status": task_data.get("status", "to do"),
            "notify_all": True
        }
        
        if assignees:
            payload["assignees"] = assignees
        
        # Add custom fields if needed
        payload["custom_fields"] = [
            # These would need to be set up in ClickUp first
            # {"id": "field_id", "value": alert.sa_id}
        ]
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload) as response:
                if response.status == 200:
                    data = await response.json()
                    task_id = data.get("id")
                    
                    logger.info(
                        "clickup_task_created",
                        task_id=task_id,
                        alert_id=alert.id[:8],
                        list_id=target_list
                    )
                    
                    # Store task ID in alert metadata
                    alert.metadata["clickup_task_id"] = task_id
                    alert.metadata["clickup_task_url"] = data.get("url")
                    
                    return True
                else:
                    error_text = await response.text()
                    logger.error(
                        "clickup_api_error",
                        status=response.status,
                        error=error_text,
                        alert_id=alert.id[:8]
                    )
                    return False
                
        except aiohttp.ClientError as e:
            logger.error("clickup_client_error", error=str(e))
            return False
    
    async def update_task(
        self,
        task_id: str,
        status: Optional[str] = None,
        priority: Optional[int] = None,
        description: Optional[str] = None
    ) -> bool:
        """
        Update an existing ClickUp task.
        
        Args:
            task_id: Task ID
            status: New status
            priority: New priority (1=urgent, 2=high, 3=normal, 4=low)
            description: New description
        
        Returns:
            True if updated successfully
        """
        url = f"{self.api_base}/task/{task_id}"
        
        payload = {}
        if status:
            payload["status"] = status
        if priority:
            payload["priority"] = priority
        if description:
            payload["description"] = description
        
        if not payload:
            return True
        
        try:
            session = await self._get_session()
            
            async with session.put(url, json=payload) as response:
                if response.status == 200:
                    logger.info("clickup_task_updated", task_id=task_id)
                    return True
                else:
                    logger.error("clickup_update_error", status=response.status)
                    return False
                
        except aiohttp.ClientError as e:
            logger.error("clickup_client_error", error=str(e))
            return False
    
    async def add_comment(
        self,
        task_id: str,
        comment: str
    ) -> bool:
        """
        Add a comment to a task.
        
        Args:
            task_id: Task ID
            comment: Comment text
        
        Returns:
            True if added successfully
        """
        url = f"{self.api_base}/task/{task_id}/comment"
        
        payload = {
            "comment_text": comment,
            "notify_all": False
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload) as response:
                if response.status == 200:
                    logger.info("clickup_comment_added", task_id=task_id)
                    return True
                else:
                    logger.error("clickup_comment_error", status=response.status)
                    return False
                
        except aiohttp.ClientError as e:
            logger.error("clickup_client_error", error=str(e))
            return False
    
    async def close_task(self, task_id: str, status: str = "complete") -> bool:
        """
        Close a task.
        
        Args:
            task_id: Task ID
            status: Closed status name (depends on your ClickUp setup)
        
        Returns:
            True if closed successfully
        """
        return await self.update_task(task_id, status=status)
    
    async def get_lists(self, folder_id: str) -> List[Dict[str, Any]]:
        """
        Get lists in a folder.
        
        Args:
            folder_id: Folder ID
        
        Returns:
            List of lists
        """
        url = f"{self.api_base}/folder/{folder_id}/list"
        
        try:
            session = await self._get_session()
            
            async with session.get(url) as response:
                if response.status == 200:
                    data = await response.json()
                    return data.get("lists", [])
                return []
                
        except aiohttp.ClientError as e:
            logger.error("clickup_client_error", error=str(e))
            return []
    
    async def send_test_task(self, message: str) -> bool:
        """
        Create a test task to verify ClickUp integration.
        
        Args:
            message: Task description text
        
        Returns:
            True if created successfully
        """
        url = f"{self.api_base}/list/{self.list_id}/task"
        
        payload = {
            "name": "🚀 DD Alerting Service Started",
            "description": message,
            "priority": 4,  # low priority
            "tags": ["dd-alerting", "startup"],
            "status": "complete",  # mark as complete immediately
            "notify_all": False
        }
        
        try:
            session = await self._get_session()
            
            async with session.post(url, json=payload) as response:
                if response.status == 200:
                    data = await response.json()
                    task_id = data.get("id")
                    logger.info("clickup_startup_task_created", task_id=task_id)
                    return True
                else:
                    error_text = await response.text()
                    logger.error(
                        "clickup_startup_error",
                        status=response.status,
                        error=error_text[:200]
                    )
                    return False
                
        except aiohttp.ClientError as e:
            logger.error("clickup_client_error", error=str(e))
            return False
