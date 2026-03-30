"""
Datadog Logs Poller

Polls Datadog Logs API for events and feeds them to the analyzer.
Includes rate limiting and retry logic.
"""

import asyncio
import json
import time
import aiohttp
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
import structlog

from ..config import get_settings

logger = structlog.get_logger(__name__)


class RateLimiter:
    """Simple rate limiter to avoid 429 errors"""
    
    def __init__(self, min_interval: float = 1.0, max_requests_per_minute: int = 30):
        self.min_interval = min_interval
        self.max_rpm = max_requests_per_minute
        self._last_request = 0.0
        self._requests_this_minute = []
    
    async def acquire(self):
        """Wait if needed before making a request"""
        now = time.time()
        
        # Clean old requests (older than 1 minute)
        self._requests_this_minute = [t for t in self._requests_this_minute if now - t < 60]
        
        # Check RPM limit
        if len(self._requests_this_minute) >= self.max_rpm:
            wait_time = 60 - (now - self._requests_this_minute[0])
            if wait_time > 0:
                logger.warning("rate_limit_rpm_wait", wait_seconds=wait_time, rpm=self.max_rpm)
                await asyncio.sleep(wait_time)
        
        # Check min interval
        elapsed = now - self._last_request
        if elapsed < self.min_interval:
            wait_time = self.min_interval - elapsed
            await asyncio.sleep(wait_time)
        
        self._last_request = time.time()
        self._requests_this_minute.append(self._last_request)


class DatadogPoller:
    """Async Datadog Logs API poller with rate limiting"""
    
    def __init__(
        self,
        api_key: Optional[str] = None,
        app_key: Optional[str] = None,
        endpoint: Optional[str] = None
    ):
        settings = get_settings()
        
        self.api_key = api_key or settings.dd_api_key
        self.app_key = app_key or settings.dd_app_key
        self.endpoint = endpoint or settings.dd_logs_endpoint
        
        self._session: Optional[aiohttp.ClientSession] = None
        self._rate_limiter = RateLimiter(min_interval=2.0, max_requests_per_minute=25)
        self._consecutive_429s = 0
    
    @property
    def headers(self) -> Dict[str, str]:
        """Request headers for session (without Content-Type)"""
        return {
            "DD-API-KEY": self.api_key,
            "DD-APPLICATION-KEY": self.app_key
        }
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create aiohttp session"""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=30)
            )
        return self._session
    
    async def close(self) -> None:
        """Close the session"""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def search_logs(
        self,
        query: str,
        from_time: Optional[str] = None,
        to_time: Optional[str] = None,
        limit: int = 100,
        max_retries: int = 3
    ) -> List[Dict[str, Any]]:
        """
        Search logs in Datadog with rate limiting and retry.
        
        Args:
            query: Datadog query string
            from_time: Start time (ISO format or relative like 'now-15m')
            to_time: End time (ISO format or relative like 'now')
            limit: Max logs to return (default 100)
            max_retries: Max retries on 429 errors
        
        Returns:
            List of log entries
        """
        settings = get_settings()
        
        from_time = from_time or f"now-{settings.default_lookback_minutes}m"
        to_time = to_time or "now"
        
        payload = {
            "filter": {
                "query": query,
                "from": from_time,
                "to": to_time
            },
            "page": {
                "limit": limit
            }
        }
        
        for attempt in range(max_retries + 1):
            # Wait for rate limiter
            await self._rate_limiter.acquire()
            
            logger.debug("datadog_request", endpoint=self.endpoint, query=query[:50], attempt=attempt)
            
            try:
                session = await self._get_session()
                
                async with session.post(
                    self.endpoint, 
                    data=json.dumps(payload),
                    headers={"Content-Type": "application/json"}
                ) as response:
                    if response.status == 403:
                        logger.error("datadog_auth_error", status=403, hint="Check API/App keys")
                        return []
                    
                    if response.status == 400:
                        error_data = await response.json()
                        errors = error_data.get("errors", [])
                        logger.error("datadog_bad_request", errors=errors, query=query)
                        return []
                    
                    if response.status == 429:
                        self._consecutive_429s += 1
                        # Exponential backoff: 5s, 15s, 45s
                        wait_time = 5 * (3 ** attempt) + self._consecutive_429s * 2
                        logger.warning(
                            "datadog_rate_limit",
                            query=query[:50],
                            attempt=attempt,
                            wait_seconds=wait_time,
                            consecutive_429s=self._consecutive_429s
                        )
                        if attempt < max_retries:
                            await asyncio.sleep(wait_time)
                            continue
                        else:
                            raise aiohttp.ClientError(f"429 Rate limit after {max_retries} retries")
                    
                    # Success - reset consecutive counter
                    self._consecutive_429s = max(0, self._consecutive_429s - 1)
                    
                    response.raise_for_status()
                    
                    data = await response.json()
                    logs = data.get("data", [])
                    
                    logger.info(
                        "datadog_search_complete",
                        query=query[:50],
                        logs_found=len(logs),
                        from_time=from_time
                    )
                    
                    return logs
                    
            except asyncio.TimeoutError:
                logger.error("datadog_timeout", query=query[:50])
                raise  # Re-raise so caller knows it's an error, not empty result
            except aiohttp.ClientError as e:
                logger.error("datadog_client_error", error=str(e)[:100], query=query[:50])
                raise  # Re-raise so caller knows it's an error, not empty result
        
        return []
    
    async def aggregate_count_logs(
        self,
        query: str,
        from_time: str,
        to_time: str,
        max_retries: int = 3
    ) -> int:
        """
        Count exactly how many logs match the query using Datadog Analytics Aggregate API.
        This gets around the 1000 logs pagination restriction and is extremely fast.
        
        Args:
            query: Datadog query string
            from_time: Start time (e.g. 'now-1h')
            to_time: End time (e.g. 'now')
            max_retries: Max retries on 429
            
        Returns:
            Exact number of matching logs.
        """
        settings = get_settings()
        endpoint = settings.dd_logs_aggregate_endpoint
        
        payload = {
            "compute": [{"aggregation": "count", "type": "total"}],
            "filter": {
                "query": query,
                "from": from_time,
                "to": to_time
            }
        }
        
        for attempt in range(max_retries + 1):
            await self._rate_limiter.acquire()
            
            logger.debug("datadog_aggregate_request", endpoint=endpoint, query=query[:50], attempt=attempt)
            
            try:
                session = await self._get_session()
                
                async with session.post(
                    endpoint, 
                    data=json.dumps(payload),
                    headers={"Content-Type": "application/json"}
                ) as response:
                    if response.status == 403:
                        logger.error("datadog_auth_error", status=403, hint="Check API/App keys")
                        return 0
                        
                    if response.status == 400:
                        error_data = await response.json()
                        errors = error_data.get("errors", [])
                        logger.error("datadog_bad_request", errors=errors, query=query)
                        return 0
                        
                    if response.status == 429:
                        self._consecutive_429s += 1
                        wait_time = 5 * (3 ** attempt) + self._consecutive_429s * 2
                        logger.warning(
                            "datadog_rate_limit",
                            query=query[:50],
                            attempt=attempt,
                            wait_seconds=wait_time,
                            consecutive_429s=self._consecutive_429s
                        )
                        if attempt < max_retries:
                            await asyncio.sleep(wait_time)
                            continue
                        else:
                            raise aiohttp.ClientError(f"429 Rate limit after {max_retries} retries")
                            
                    self._consecutive_429s = max(0, self._consecutive_429s - 1)
                    response.raise_for_status()
                    
                    data = await response.json()
                    
                    # Extract the total count from the aggregate response
                    # Usually paths are data -> buckets -> 0 -> computes -> c0
                    try:
                        buckets = data.get("data", {}).get("buckets", [])
                        if not buckets:
                            return 0
                        
                        computes = buckets[0].get("computes", {})
                        # API usually returns {"c0": <count>} for the first compute item
                        count = list(computes.values())[0] if computes else 0
                        
                        logger.info(
                            "datadog_aggregate_complete",
                            query=query[:50],
                            count=count,
                            from_time=from_time
                        )
                        return int(count)
                    except (IndexError, KeyError, ValueError) as e:
                        logger.error("datadog_aggregate_parse_error", error=str(e), data=data)
                        return 0
                        
            except asyncio.TimeoutError:
                logger.error("datadog_timeout", query=query[:50])
                raise
            except aiohttp.ClientError as e:
                logger.error("datadog_client_error", error=str(e)[:100], query=query[:50])
                raise
                
        return 0

    async def count_logs(
        self,
        query: str,
        from_time: Optional[str] = None,
        to_time: Optional[str] = None
    ) -> int:
        """
        Count logs matching query. Uses Datadog Analytics Aggregate API for accurate counts.
        """
        settings = get_settings()
        from_time = from_time or f"now-{settings.default_lookback_minutes}m"
        to_time = to_time or "now"
        return await self.aggregate_count_logs(query, from_time, to_time)
    
    async def count_error_logs(
        self,
        from_time: Optional[str] = None,
        to_time: Optional[str] = None,
        service_filter: Optional[str] = None,
        limit: int = 1000
    ) -> Dict[str, Any]:
        """
        Count logs with status:error from Datadog.
        
        Args:
            from_time: Start time (e.g., 'now-15m')
            to_time: End time (e.g., 'now')
            service_filter: Optional service name filter
            limit: Max logs to count
        
        Returns:
            Dict with error counts by service and sample errors
        """
        settings = get_settings()
        from_time = from_time or f"now-{settings.log_error_check_window}"
        to_time = to_time or "now"
        
        # Build query for error logs
        query = "status:error"
        if service_filter:
            query = f"status:error service:{service_filter}"
        
        logs = await self.search_logs(query, from_time=from_time, to_time=to_time, limit=limit)
        
        # Group by service
        by_service = {}
        sample_errors = []
        
        for log in logs:
            attrs = log.get("attributes", {})
            service = attrs.get("service", "unknown")
            message = attrs.get("message", "")[:500]
            timestamp = attrs.get("timestamp", "")
            
            if service not in by_service:
                by_service[service] = {"count": 0, "samples": []}
            by_service[service]["count"] += 1
            
            # Keep up to 3 samples per service
            if len(by_service[service]["samples"]) < 3:
                by_service[service]["samples"].append({
                    "message": message,
                    "timestamp": timestamp
                })
            
            # Keep global samples (first 5 errors)
            if len(sample_errors) < 5:
                sample_errors.append({
                    "service": service,
                    "message": message,
                    "timestamp": timestamp
                })
        
        return {
            "total_errors": len(logs),
            "by_service": by_service,
            "sample_errors": sample_errors,
            "from_time": from_time,
            "to_time": to_time,
            "checked_at": datetime.utcnow().isoformat()
        }
    
    async def check_traffic(
        self,
        sa_id: str,
        timeframe_minutes: int = 15
    ) -> Dict[str, Any]:
        """
        Check if there's traffic for a specific SA.
        
        Args:
            sa_id: Settlement Account ID
            timeframe_minutes: Lookback window
        
        Returns:
            Dict with traffic status and sample logs
        """
        query = f'*{sa_id}*'
        from_time = f"now-{timeframe_minutes}m"
        
        logs = await self.search_logs(query, from_time=from_time, limit=10)
        
        result = {
            "sa_id": sa_id,
            "has_traffic": len(logs) > 0,
            "log_count": len(logs),
            "timeframe_minutes": timeframe_minutes,
            "checked_at": datetime.utcnow().isoformat(),
            "sample_logs": logs[:3] if logs else []
        }
        
        logger.info(
            "traffic_check_complete",
            sa_id=sa_id,
            has_traffic=result["has_traffic"],
            log_count=result["log_count"]
        )
        
        return result
    
    async def get_error_logs(
        self,
        sa_id: Optional[str] = None,
        error_patterns: Optional[List[str]] = None,
        timeframe_minutes: int = 15,
        limit: int = 50
    ) -> List[Dict[str, Any]]:
        """
        Get error logs.
        
        Args:
            sa_id: Optional SA filter
            error_patterns: Custom error patterns
            timeframe_minutes: Lookback window
            limit: Max logs
        
        Returns:
            List of error logs
        """
        if error_patterns:
            pattern_query = " OR ".join(f'"{p}"' for p in error_patterns)
        else:
            pattern_query = "status:error OR error OR exception OR failed"
        
        if sa_id:
            query = f'*{sa_id}* ({pattern_query})'
        else:
            query = pattern_query
        
        from_time = f"now-{timeframe_minutes}m"
        
        return await self.search_logs(query, from_time=from_time, limit=limit)
    
    def extract_log_fields(self, log: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract important fields from a log entry.
        
        Args:
            log: Raw log entry from Datadog
        
        Returns:
            Dict with extracted fields
        """
        attributes = log.get("attributes", {})
        
        # Basic fields
        message = attributes.get("message", "")
        timestamp = attributes.get("timestamp", "")
        service = attributes.get("service", "")
        status = attributes.get("status", "")
        
        # HTTP/APM fields for latency analysis
        duration = attributes.get("duration")  # in nanoseconds
        http_attributes = attributes.get("http", {}) or {}
        path = http_attributes.get("url_details", {}).get("path", "")
        method = http_attributes.get("method", "")
        status_code = http_attributes.get("status_code")
        
        # Also check network attributes
        network = attributes.get("network", {}) or {}
        if not path:
            path = network.get("destination", {}).get("path", "")
        
        # Get service from tags if not in attributes
        if not service:
            tags = attributes.get("tags", [])
            if isinstance(tags, list):
                for tag in tags:
                    if isinstance(tag, str) and tag.startswith("service:"):
                        service = tag.split(":", 1)[1]
                        break
        
        # Extract IDs from message
        import re
        ids = {}
        
        id_patterns = {
            "sa_id": r'(SA\d{18})',
            "client_reference_id": r'clientReferenceId["\s:=]+([A-Za-z0-9_-]+)',
            "order_id": r'orderId["\s:=]+([A-Za-z0-9_-]+)',
            "intent_id": r'intentId["\s:=]+([A-Za-z0-9_-]+)',
            "transaction_id": r'transactionId["\s:=]+([A-Za-z0-9_-]+)',
        }
        
        for id_name, pattern in id_patterns.items():
            matches = re.findall(pattern, message, re.IGNORECASE)
            if matches:
                ids[id_name] = list(set(matches))
        
        return {
            "message": message,
            "timestamp": timestamp,
            "service": service or "unknown",
            "status": status,
            "duration": duration,  # nanoseconds
            "path": path,
            "method": method,
            "status_code": status_code,
            "ids": ids,
            "raw": log
        }
    
    async def get_conversion_stats(
        self,
        from_time: str = "now-1h",
        to_time: str = "now"
    ) -> Dict[str, Any]:
        """
        Get accurate conversion statistics based on partner callbacks and payment statuses.
        
        Counts success/fail by analyzing:
        - partner-payment-callback (final payment status from processing)
        - webhook/deposit/success, webhook/withdrawal/success (success callbacks)
        - webhook/deposit/cancel, etc. (failure callbacks)
        - Payment status transitions in logs
        
        Returns:
            Dict with conversion stats by provider and global
        """
        # Define success patterns (final successful states)
        success_patterns = [
            "CAPTURED", "DEPOSITED", "COMPLETED", "SUCCESS",
            "deposit/success", "withdrawal/success", "transfer/success"
        ]
        
        # Define failure patterns
        failure_patterns = [
            "DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED", "CANCELLED",
            "deposit/cancel", "deposit/fail", "withdrawal/fail", "transfer/fail",
            "error", "timeout"
        ]
        
        provider_stats = {}
        global_stats = {"success": 0, "failed": 0, "by_error_type": {}}
        
        # 1. Query success callbacks from partner adapters
        success_query = (
            'service:partner-* ('
            '@http.url_details.path:*success* OR '
            '"CAPTURED" OR "DEPOSITED" OR "COMPLETED"'
            ')'
        )
        
        try:
            success_logs = await self.search_logs(success_query, from_time=from_time, to_time=to_time, limit=1000)
            
            for log in success_logs:
                attrs = log.get("attributes", {})
                service = attrs.get("service", "")
                message = attrs.get("message", "").upper()
                
                # Extract provider name from service
                provider = service.replace("partner-", "").replace("-adapter", "")
                if not provider or provider.startswith("client"):
                    continue
                
                if provider not in provider_stats:
                    provider_stats[provider] = {"success": 0, "failed": 0, "by_error_type": {}}
                
                # Check if it's really a success
                if any(p.upper() in message or p.upper() in str(attrs) for p in success_patterns):
                    provider_stats[provider]["success"] += 1
                    global_stats["success"] += 1
                    
        except Exception as e:
            logger.warning("conversion_success_query_failed", error=str(e))
        
        # 2. Query failure callbacks  
        failure_query = (
            'service:partner-* ('
            '@http.url_details.path:*cancel* OR @http.url_details.path:*fail* OR '
            '"DECLINED" OR "FAILED" OR "EXPIRED" OR "REJECTED" OR "CANCELED"'
            ')'
        )
        
        try:
            failure_logs = await self.search_logs(failure_query, from_time=from_time, to_time=to_time, limit=1000)
            
            for log in failure_logs:
                attrs = log.get("attributes", {})
                service = attrs.get("service", "")
                message = attrs.get("message", "").upper()
                
                provider = service.replace("partner-", "").replace("-adapter", "")
                if not provider or provider.startswith("client"):
                    continue
                
                if provider not in provider_stats:
                    provider_stats[provider] = {"success": 0, "failed": 0, "by_error_type": {}}
                
                # Determine error type
                error_type = "OTHER"
                for err in ["DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"]:
                    if err in message:
                        error_type = err
                        break
                
                provider_stats[provider]["failed"] += 1
                provider_stats[provider]["by_error_type"][error_type] = \
                    provider_stats[provider]["by_error_type"].get(error_type, 0) + 1
                
                global_stats["failed"] += 1
                global_stats["by_error_type"][error_type] = \
                    global_stats["by_error_type"].get(error_type, 0) + 1
                    
        except Exception as e:
            logger.warning("conversion_failure_query_failed", error=str(e))
        
        # 3. Also get stats from processing service callbacks
        processing_query = (
            'service:processing ('
            '@http.url_details.path:*callback* OR '
            '"status changed" OR "payment status"'
            ')'
        )
        
        try:
            processing_logs = await self.search_logs(processing_query, from_time=from_time, to_time=to_time, limit=1000)
            
            for log in processing_logs:
                attrs = log.get("attributes", {})
                message = attrs.get("message", "").upper()
                
                # Try to extract provider from message
                provider = "processing"
                for p in ["MONETA", "SBER", "UZUM", "DURIANPAY", "TBANK", "PLAT"]:
                    if p in message:
                        provider = p.lower()
                        break
                
                if provider not in provider_stats:
                    provider_stats[provider] = {"success": 0, "failed": 0, "by_error_type": {}}
                
                is_success = any(s in message for s in ["CAPTURED", "DEPOSITED", "COMPLETED", "SUCCESS"])
                is_failure = any(f in message for f in ["DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"])
                
                if is_success:
                    provider_stats[provider]["success"] += 1
                    global_stats["success"] += 1
                elif is_failure:
                    provider_stats[provider]["failed"] += 1
                    global_stats["failed"] += 1
                    
                    for err in ["DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"]:
                        if err in message:
                            provider_stats[provider]["by_error_type"][err] = \
                                provider_stats[provider]["by_error_type"].get(err, 0) + 1
                            global_stats["by_error_type"][err] = \
                                global_stats["by_error_type"].get(err, 0) + 1
                            break
                            
        except Exception as e:
            logger.warning("conversion_processing_query_failed", error=str(e))
        
        # Calculate conversion rates
        total = global_stats["success"] + global_stats["failed"]
        global_conversion = (global_stats["success"] / total * 100) if total > 0 else 0
        
        provider_conversions = {}
        for prov, stats in provider_stats.items():
            prov_total = stats["success"] + stats["failed"]
            stats["total"] = prov_total
            stats["conversion"] = (stats["success"] / prov_total * 100) if prov_total > 0 else 0
            provider_conversions[prov] = stats
        
        return {
            "global": {
                "success": global_stats["success"],
                "failed": global_stats["failed"],
                "total": total,
                "conversion": global_conversion,
                "by_error_type": global_stats["by_error_type"]
            },
            "by_provider": provider_conversions,
            "from_time": from_time,
            "to_time": to_time
        }
    
    async def get_monitors(
        self,
        tags: Optional[List[str]] = None,
        monitor_tags: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Get all Datadog monitors.
        
        Args:
            tags: Filter by tags (e.g., ["env:prod"])
            monitor_tags: Filter by monitor tags
        
        Returns:
            List of monitor objects
        """
        settings = get_settings()
        endpoint = settings.dd_monitors_endpoint
        
        params = {}
        if tags:
            params["tags"] = ",".join(tags)
        if monitor_tags:
            params["monitor_tags"] = monitor_tags
        
        await self._rate_limiter.acquire()
        
        try:
            session = await self._get_session()
            
            async with session.get(endpoint, params=params) as response:
                if response.status == 403:
                    logger.error("datadog_monitors_auth_error", status=403)
                    return []
                
                if response.status == 429:
                    logger.warning("datadog_monitors_rate_limit")
                    return []
                
                response.raise_for_status()
                monitors = await response.json()
                
                logger.info(
                    "datadog_monitors_fetched",
                    count=len(monitors)
                )
                
                return monitors
                
        except Exception as e:
            logger.error("datadog_monitors_error", error=str(e)[:100])
            return []
    
    async def get_monitor_status(
        self,
        group_states: str = "alert,warn"
    ) -> Dict[str, Any]:
        """
        Get status summary of all monitors.
        
        Args:
            group_states: States to include (alert,warn,no data,ok)
        
        Returns:
            Dict with monitor status summary
        """
        monitors = await self.get_monitors()
        
        if not monitors:
            return {
                "total": 0,
                "by_status": {},
                "alerting": [],
                "warning": [],
                "ok": [],
                "no_data": []
            }
        
        # Group by status
        by_status = {}
        alerting = []
        warning = []
        ok_list = []
        no_data = []
        
        for monitor in monitors:
            state = monitor.get("overall_state", "Unknown")
            name = monitor.get("name", "Unknown")
            monitor_id = monitor.get("id")
            tags = monitor.get("tags", [])
            message = monitor.get("message", "")
            
            by_status[state] = by_status.get(state, 0) + 1
            
            monitor_info = {
                "id": monitor_id,
                "name": name,
                "state": state,
                "tags": tags,
                "message": message[:200] if message else "",
                "type": monitor.get("type", "unknown"),
                "query": monitor.get("query", "")[:200]
            }
            
            if state == "Alert":
                alerting.append(monitor_info)
            elif state == "Warn":
                warning.append(monitor_info)
            elif state == "OK":
                ok_list.append(monitor_info)
            elif state == "No Data":
                no_data.append(monitor_info)
        
        return {
            "total": len(monitors),
            "by_status": by_status,
            "alerting": alerting,
            "warning": warning,
            "ok": ok_list,
            "no_data": no_data,
            "checked_at": datetime.utcnow().isoformat()
        }
    
    async def get_alerting_monitors(self) -> List[Dict[str, Any]]:
        """
        Get only monitors that are currently alerting or warning.
        
        Returns:
            List of alerting/warning monitors
        """
        status = await self.get_monitor_status()
        return status.get("alerting", []) + status.get("warning", [])


# Convenience functions for sync usage
def create_poller() -> DatadogPoller:
    """Create a new poller instance"""
    return DatadogPoller()
