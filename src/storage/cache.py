"""
Alert Cache using Redis

Handles cooldowns, rate limiting, and temporary state.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
import json
import structlog

from ..config import get_settings

logger = structlog.get_logger(__name__)

# Try to import redis, fallback to in-memory if not available
try:
    import redis.asyncio as aioredis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False


class InMemoryCache:
    """Simple in-memory cache fallback"""
    
    def __init__(self):
        self._data: Dict[str, Any] = {}
        self._expiry: Dict[str, datetime] = {}
    
    async def get(self, key: str) -> Optional[str]:
        """Get value"""
        self._cleanup()
        if key in self._expiry and datetime.utcnow() > self._expiry[key]:
            del self._data[key]
            del self._expiry[key]
            return None
        return self._data.get(key)
    
    async def set(self, key: str, value: str, ex: Optional[int] = None) -> None:
        """Set value with optional expiry (seconds)"""
        self._data[key] = value
        if ex:
            self._expiry[key] = datetime.utcnow() + timedelta(seconds=ex)
    
    async def delete(self, key: str) -> None:
        """Delete key"""
        self._data.pop(key, None)
        self._expiry.pop(key, None)
    
    async def exists(self, key: str) -> bool:
        """Check if key exists"""
        val = await self.get(key)
        return val is not None
    
    async def incr(self, key: str) -> int:
        """Increment value"""
        val = await self.get(key)
        new_val = int(val or 0) + 1
        self._data[key] = str(new_val)
        return new_val
    
    async def close(self) -> None:
        """Clear cache"""
        self._data.clear()
        self._expiry.clear()
    
    def _cleanup(self) -> None:
        """Remove expired keys"""
        now = datetime.utcnow()
        expired = [k for k, v in self._expiry.items() if now > v]
        for k in expired:
            self._data.pop(k, None)
            self._expiry.pop(k, None)


class AlertCache:
    """Alert caching and rate limiting"""
    
    def __init__(self, redis_url: Optional[str] = None):
        settings = get_settings()
        self.redis_url = redis_url or settings.redis_url
        
        self._client = None
        self._use_redis = False
    
    async def init(self) -> None:
        """Initialize cache"""
        if self.redis_url and REDIS_AVAILABLE:
            try:
                self._client = aioredis.from_url(
                    self.redis_url,
                    encoding="utf-8",
                    decode_responses=True
                )
                # Test connection
                await self._client.ping()
                self._use_redis = True
                logger.info("redis_cache_initialized", url=self.redis_url[:30])
            except Exception as e:
                logger.warning("redis_init_failed", error=str(e), fallback="in-memory")
                self._client = InMemoryCache()
        else:
            self._client = InMemoryCache()
            logger.info("in_memory_cache_initialized")
    
    async def close(self) -> None:
        """Close cache connection"""
        if self._client:
            await self._client.close()
    
    # Cooldown management
    
    async def set_cooldown(self, key: str, seconds: int) -> None:
        """Set cooldown for a rule/SA combination"""
        cooldown_key = f"cooldown:{key}"
        await self._client.set(cooldown_key, "1", ex=seconds)
        logger.debug("cooldown_set", key=key, seconds=seconds)
    
    async def is_in_cooldown(self, key: str) -> bool:
        """Check if key is in cooldown"""
        cooldown_key = f"cooldown:{key}"
        return await self._client.exists(cooldown_key)
    
    async def clear_cooldown(self, key: str) -> None:
        """Clear cooldown"""
        cooldown_key = f"cooldown:{key}"
        await self._client.delete(cooldown_key)
    
    # Rate limiting
    
    async def check_rate_limit(
        self,
        key: str,
        max_count: int,
        window_seconds: int
    ) -> bool:
        """
        Check if action is within rate limit.
        
        Args:
            key: Rate limit key
            max_count: Max actions in window
            window_seconds: Window size in seconds
        
        Returns:
            True if within limit, False if exceeded
        """
        rate_key = f"rate:{key}"
        
        count = await self._client.incr(rate_key)
        
        if count == 1:
            # First request in window, set expiry
            await self._client.set(rate_key, "1", ex=window_seconds)
        
        return count <= max_count
    
    # Alert state
    
    async def get_last_alert_time(self, rule_id: str, sa_id: Optional[str] = None) -> Optional[datetime]:
        """Get last alert time for rule/SA"""
        key = f"last_alert:{rule_id}:{sa_id or 'global'}"
        val = await self._client.get(key)
        
        if val:
            return datetime.fromisoformat(val)
        return None
    
    async def set_last_alert_time(self, rule_id: str, sa_id: Optional[str] = None) -> None:
        """Set last alert time"""
        key = f"last_alert:{rule_id}:{sa_id or 'global'}"
        await self._client.set(key, datetime.utcnow().isoformat())
    
    # Alert deduplication
    
    async def is_duplicate_alert(
        self,
        alert_hash: str,
        dedup_window_seconds: int = 300
    ) -> bool:
        """
        Check if this is a duplicate alert.
        
        Args:
            alert_hash: Hash of alert key fields
            dedup_window_seconds: Deduplication window
        
        Returns:
            True if duplicate, False if new
        """
        key = f"dedup:{alert_hash}"
        
        if await self._client.exists(key):
            return True
        
        await self._client.set(key, "1", ex=dedup_window_seconds)
        return False
    
    # Metrics cache
    
    async def cache_traffic_count(
        self,
        sa_id: str,
        count: int,
        ttl_seconds: int = 60
    ) -> None:
        """Cache traffic count for SA"""
        key = f"traffic:{sa_id}"
        await self._client.set(key, str(count), ex=ttl_seconds)
    
    async def get_traffic_count(self, sa_id: str) -> Optional[int]:
        """Get cached traffic count"""
        key = f"traffic:{sa_id}"
        val = await self._client.get(key)
        return int(val) if val else None


# Global cache instance
_cache: Optional[AlertCache] = None


async def get_cache() -> AlertCache:
    """Get or create cache instance"""
    global _cache
    if _cache is None:
        _cache = AlertCache()
        await _cache.init()
    return _cache
