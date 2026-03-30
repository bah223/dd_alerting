"""
Log Store

Local storage for Datadog logs to enable AI analysis.
Uses SQLite with automatic rotation.
"""

import json
import hashlib
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
import structlog

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Text, DateTime, Integer, Index, select, delete, func

from ..config import get_settings

logger = structlog.get_logger(__name__)


class LogBase(DeclarativeBase):
    """SQLAlchemy base for logs"""
    pass


class LogRecord(LogBase):
    """Stored log entry"""
    
    __tablename__ = "stored_logs"
    
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    log_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)  # Hash of content
    
    # Source info
    sa_id: Mapped[Optional[str]] = mapped_column(String(50), index=True, nullable=True)
    service: Mapped[Optional[str]] = mapped_column(String(255), index=True, nullable=True)
    host: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    
    # Log data
    status: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)  # info, warn, error
    message: Mapped[str] = mapped_column(Text)
    raw_data: Mapped[str] = mapped_column(Text)  # Full JSON from Datadog
    
    # Timestamps
    log_timestamp: Mapped[datetime] = mapped_column(DateTime, index=True)
    stored_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    
    __table_args__ = (
        Index("idx_logs_sa_timestamp", "sa_id", "log_timestamp"),
        Index("idx_logs_service_timestamp", "service", "log_timestamp"),
    )


class AnalysisRecord(LogBase):
    """AI analysis results cache"""
    
    __tablename__ = "analysis_cache"
    
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    query_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    
    query_type: Mapped[str] = mapped_column(String(50))  # summary, pattern, anomaly
    query_params: Mapped[str] = mapped_column(Text)  # JSON
    
    result: Mapped[str] = mapped_column(Text)
    provider: Mapped[str] = mapped_column(String(50))  # lm_studio, openrouter
    
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    expires_at: Mapped[datetime] = mapped_column(DateTime, index=True)


class LogStore:
    """
    Local log storage with retention policy.
    
    Features:
    - Store logs from Datadog queries
    - Search by SA, service, time range
    - Automatic cleanup of old logs
    - Analysis result caching
    """
    
    def __init__(
        self,
        db_path: Optional[str] = None,
        retention_hours: int = 72  # Keep logs for 3 days
    ):
        settings = get_settings()
        self.db_path = db_path or "sqlite+aiosqlite:///./data/logs_store.db"
        self.retention_hours = retention_hours
        
        self.engine = create_async_engine(
            self.db_path,
            echo=False,
            pool_pre_ping=True
        )
        
        self.session_factory = async_sessionmaker(
            self.engine,
            class_=AsyncSession,
            expire_on_commit=False
        )
    
    async def init(self) -> None:
        """Initialize database"""
        async with self.engine.begin() as conn:
            await conn.run_sync(LogBase.metadata.create_all)
        logger.info("log_store_initialized", db=self.db_path[:50])
    
    async def close(self) -> None:
        """Close database"""
        await self.engine.dispose()
    
    def _compute_log_id(self, log_data: Dict[str, Any]) -> str:
        """Compute unique ID for log entry"""
        # Use id from Datadog if available, else hash content
        if "id" in log_data:
            return log_data["id"]
        
        content = json.dumps(log_data, sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()[:64]
    
    def _extract_log_info(self, log_data: Dict[str, Any]) -> Dict[str, Any]:
        """Extract relevant fields from Datadog log"""
        attributes = log_data.get("attributes", {})
        
        # Try to find SA ID in message or attributes
        message = attributes.get("message", "")
        sa_id = None
        
        # Look for SA pattern in message
        import re
        sa_match = re.search(r'SA\d{18,22}', message)
        if sa_match:
            sa_id = sa_match.group(0)
        
        # Parse timestamp
        timestamp_str = attributes.get("timestamp") or log_data.get("id", "")[:26]
        try:
            log_timestamp = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
        except:
            log_timestamp = datetime.utcnow()
        
        return {
            "sa_id": sa_id,
            "service": attributes.get("service"),
            "host": attributes.get("host"),
            "status": attributes.get("status"),
            "message": message[:10000],  # Limit message size
            "log_timestamp": log_timestamp
        }
    
    async def store_logs(self, logs: List[Dict[str, Any]]) -> int:
        """
        Store logs from Datadog response.
        
        Args:
            logs: List of log entries from Datadog API
        
        Returns:
            Number of new logs stored
        """
        if not logs:
            return 0
        
        stored_count = 0
        
        async with self.session_factory() as session:
            for log_data in logs:
                log_id = self._compute_log_id(log_data)
                
                # Check if already exists
                result = await session.execute(
                    select(LogRecord.id).where(LogRecord.log_id == log_id)
                )
                if result.scalar():
                    continue
                
                # Extract info and store
                info = self._extract_log_info(log_data)
                
                record = LogRecord(
                    log_id=log_id,
                    sa_id=info["sa_id"],
                    service=info["service"],
                    host=info["host"],
                    status=info["status"],
                    message=info["message"],
                    raw_data=json.dumps(log_data),
                    log_timestamp=info["log_timestamp"]
                )
                
                session.add(record)
                stored_count += 1
            
            await session.commit()
        
        if stored_count > 0:
            logger.info("logs_stored", count=stored_count)
        
        return stored_count
    
    async def get_logs(
        self,
        sa_id: Optional[str] = None,
        service: Optional[str] = None,
        status: Optional[str] = None,
        hours: int = 24,
        limit: int = 1000
    ) -> List[Dict[str, Any]]:
        """
        Get stored logs with filters.
        
        Args:
            sa_id: Filter by SA ID
            service: Filter by service name
            status: Filter by status (error, warn, info)
            hours: Look back N hours
            limit: Max logs to return
        
        Returns:
            List of log dicts
        """
        since = datetime.utcnow() - timedelta(hours=hours)
        
        async with self.session_factory() as session:
            query = select(LogRecord).where(
                LogRecord.log_timestamp >= since
            )
            
            if sa_id:
                query = query.where(LogRecord.sa_id == sa_id)
            if service:
                query = query.where(LogRecord.service == service)
            if status:
                query = query.where(LogRecord.status == status)
            
            query = query.order_by(LogRecord.log_timestamp.desc()).limit(limit)
            
            result = await session.execute(query)
            records = result.scalars().all()
            
            return [
                {
                    "id": r.log_id,
                    "sa_id": r.sa_id,
                    "service": r.service,
                    "status": r.status,
                    "message": r.message,
                    "timestamp": r.log_timestamp.isoformat(),
                    "raw": json.loads(r.raw_data) if r.raw_data else None
                }
                for r in records
            ]
    
    async def get_log_summary(
        self,
        hours: int = 24
    ) -> Dict[str, Any]:
        """Get summary statistics for stored logs"""
        since = datetime.utcnow() - timedelta(hours=hours)
        
        async with self.session_factory() as session:
            # Total count
            total_result = await session.execute(
                select(func.count(LogRecord.id)).where(
                    LogRecord.log_timestamp >= since
                )
            )
            total = total_result.scalar() or 0
            
            # Count by status
            status_result = await session.execute(
                select(
                    LogRecord.status,
                    func.count(LogRecord.id)
                ).where(
                    LogRecord.log_timestamp >= since
                ).group_by(LogRecord.status)
            )
            by_status = {row[0] or "unknown": row[1] for row in status_result}
            
            # Count by service
            service_result = await session.execute(
                select(
                    LogRecord.service,
                    func.count(LogRecord.id)
                ).where(
                    LogRecord.log_timestamp >= since
                ).group_by(LogRecord.service).limit(10)
            )
            by_service = {row[0] or "unknown": row[1] for row in service_result}
            
            return {
                "total": total,
                "hours": hours,
                "by_status": by_status,
                "by_service": by_service
            }
    
    async def cleanup_old_logs(self) -> int:
        """Remove logs older than retention period"""
        cutoff = datetime.utcnow() - timedelta(hours=self.retention_hours)
        
        async with self.session_factory() as session:
            result = await session.execute(
                delete(LogRecord).where(LogRecord.log_timestamp < cutoff)
            )
            await session.commit()
            
            deleted = result.rowcount
            if deleted > 0:
                logger.info("logs_cleaned_up", deleted=deleted)
            
            return deleted
    
    # Analysis caching
    
    async def get_cached_analysis(
        self,
        query_type: str,
        query_params: Dict[str, Any]
    ) -> Optional[str]:
        """Get cached analysis result"""
        query_hash = hashlib.sha256(
            f"{query_type}:{json.dumps(query_params, sort_keys=True)}".encode()
        ).hexdigest()
        
        async with self.session_factory() as session:
            result = await session.execute(
                select(AnalysisRecord).where(
                    AnalysisRecord.query_hash == query_hash,
                    AnalysisRecord.expires_at > datetime.utcnow()
                )
            )
            record = result.scalar()
            
            if record:
                return record.result
        
        return None
    
    async def cache_analysis(
        self,
        query_type: str,
        query_params: Dict[str, Any],
        result: str,
        provider: str,
        ttl_minutes: int = 30
    ) -> None:
        """Cache analysis result"""
        query_hash = hashlib.sha256(
            f"{query_type}:{json.dumps(query_params, sort_keys=True)}".encode()
        ).hexdigest()
        
        async with self.session_factory() as session:
            # Delete existing
            await session.execute(
                delete(AnalysisRecord).where(
                    AnalysisRecord.query_hash == query_hash
                )
            )
            
            record = AnalysisRecord(
                query_hash=query_hash,
                query_type=query_type,
                query_params=json.dumps(query_params),
                result=result,
                provider=provider,
                expires_at=datetime.utcnow() + timedelta(minutes=ttl_minutes)
            )
            
            session.add(record)
            await session.commit()
