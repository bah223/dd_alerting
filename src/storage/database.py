"""
Database storage using SQLAlchemy

Stores alerts, rules evaluation history, and state.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from contextlib import asynccontextmanager
import structlog

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Text, DateTime, Boolean, Integer, select, update, delete

from ..config import get_settings
from ..models import Alert, AlertStatus, AlertSeverity

logger = structlog.get_logger(__name__)


class Base(DeclarativeBase):
    """SQLAlchemy base class"""
    pass


class AlertRecord(Base):
    """Alert database model"""
    
    __tablename__ = "alerts"
    
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    rule_id: Mapped[str] = mapped_column(String(255), index=True)
    rule_type: Mapped[str] = mapped_column(String(50))
    
    sa_id: Mapped[Optional[str]] = mapped_column(String(50), index=True, nullable=True)
    merchant_name: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    service: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    
    severity: Mapped[str] = mapped_column(String(20), default="warning")
    status: Mapped[str] = mapped_column(String(20), default="active", index=True)
    title: Mapped[str] = mapped_column(String(500))
    message: Mapped[str] = mapped_column(Text)
    
    query: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    log_count: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    
    tags: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON
    alert_metadata: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON
    notifications_sent: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON
    
    triggered_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)
    acknowledged_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)


class RuleEvaluationRecord(Base):
    """Rule evaluation history"""
    
    __tablename__ = "rule_evaluations"
    
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    rule_id: Mapped[str] = mapped_column(String(255), index=True)
    sa_id: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    
    evaluated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)
    log_count: Mapped[int] = mapped_column(Integer, default=0)
    triggered: Mapped[bool] = mapped_column(Boolean, default=False)
    alert_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)


class Database:
    """Async database manager"""
    
    def __init__(self, url: Optional[str] = None):
        settings = get_settings()
        self.url = url or settings.database_url
        
        self.engine = create_async_engine(
            self.url,
            echo=False,
            pool_pre_ping=True
        )
        
        self.session_factory = async_sessionmaker(
            self.engine,
            class_=AsyncSession,
            expire_on_commit=False
        )
    
    async def init(self) -> None:
        """Initialize database (create tables)"""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        logger.info("database_initialized", url=self.url[:50])
    
    async def close(self) -> None:
        """Close database connection"""
        await self.engine.dispose()
    
    @asynccontextmanager
    async def session(self):
        """Get a database session"""
        async with self.session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
    
    # Alert operations
    
    async def save_alert(self, alert: Alert) -> None:
        """Save an alert to database"""
        import json
        
        record = AlertRecord(
            id=alert.id,
            rule_id=alert.rule_id,
            rule_type=alert.rule_type,
            sa_id=alert.sa_id,
            merchant_name=alert.merchant_name,
            service=alert.service,
            severity=alert.severity.value,
            status=alert.status.value,
            title=alert.title,
            message=alert.message,
            query=alert.query,
            log_count=alert.log_count,
            tags=json.dumps(alert.tags),
            alert_metadata=json.dumps(alert.metadata),
            notifications_sent=json.dumps(alert.notifications_sent),
            triggered_at=alert.triggered_at,
            acknowledged_at=alert.acknowledged_at,
            resolved_at=alert.resolved_at
        )
        
        async with self.session() as session:
            session.add(record)
        
        logger.debug("alert_saved", alert_id=alert.id[:8])
    
    async def get_alert(self, alert_id: str) -> Optional[Alert]:
        """Get alert by ID"""
        import json
        
        async with self.session() as session:
            result = await session.execute(
                select(AlertRecord).where(AlertRecord.id == alert_id)
            )
            record = result.scalar_one_or_none()
            
            if not record:
                return None
            
            return Alert(
                id=record.id,
                rule_id=record.rule_id,
                rule_type=record.rule_type,
                sa_id=record.sa_id,
                merchant_name=record.merchant_name,
                service=record.service,
                severity=AlertSeverity(record.severity),
                status=AlertStatus(record.status),
                title=record.title,
                message=record.message,
                query=record.query,
                log_count=record.log_count,
                tags=json.loads(record.tags) if record.tags else [],
                metadata=json.loads(record.alert_metadata) if record.alert_metadata else {},
                notifications_sent=json.loads(record.notifications_sent) if record.notifications_sent else [],
                triggered_at=record.triggered_at,
                acknowledged_at=record.acknowledged_at,
                resolved_at=record.resolved_at
            )
    
    async def get_active_alerts(
        self,
        sa_id: Optional[str] = None,
        limit: int = 100
    ) -> List[Alert]:
        """Get active alerts"""
        import json
        
        async with self.session() as session:
            query = select(AlertRecord).where(
                AlertRecord.status.in_(["active", "acknowledged"])
            )
            
            if sa_id:
                query = query.where(AlertRecord.sa_id == sa_id)
            
            query = query.order_by(AlertRecord.triggered_at.desc()).limit(limit)
            
            result = await session.execute(query)
            records = result.scalars().all()
            
            return [
                Alert(
                    id=r.id,
                    rule_id=r.rule_id,
                    rule_type=r.rule_type,
                    sa_id=r.sa_id,
                    merchant_name=r.merchant_name,
                    severity=AlertSeverity(r.severity),
                    status=AlertStatus(r.status),
                    title=r.title,
                    message=r.message,
                    query=r.query,
                    log_count=r.log_count,
                    tags=json.loads(r.tags) if r.tags else [],
                    triggered_at=r.triggered_at
                )
                for r in records
            ]
    
    async def update_alert_status(
        self,
        alert_id: str,
        status: AlertStatus,
        by: str = "system"
    ) -> bool:
        """Update alert status"""
        async with self.session() as session:
            values = {"status": status.value}
            
            if status == AlertStatus.ACKNOWLEDGED:
                values["acknowledged_at"] = datetime.utcnow()
            elif status == AlertStatus.RESOLVED:
                values["resolved_at"] = datetime.utcnow()
            
            result = await session.execute(
                update(AlertRecord)
                .where(AlertRecord.id == alert_id)
                .values(**values)
            )
            
            return result.rowcount > 0
    
    async def get_alerts_history(
        self,
        sa_id: Optional[str] = None,
        from_time: Optional[datetime] = None,
        to_time: Optional[datetime] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Get alerts history for reporting"""
        async with self.session() as session:
            query = select(AlertRecord)
            
            if sa_id:
                query = query.where(AlertRecord.sa_id == sa_id)
            if from_time:
                query = query.where(AlertRecord.triggered_at >= from_time)
            if to_time:
                query = query.where(AlertRecord.triggered_at <= to_time)
            
            query = query.order_by(AlertRecord.triggered_at.desc()).limit(limit)
            
            result = await session.execute(query)
            records = result.scalars().all()
            
            return [
                {
                    "id": r.id,
                    "rule_type": r.rule_type,
                    "sa_id": r.sa_id,
                    "merchant_name": r.merchant_name,
                    "severity": r.severity,
                    "status": r.status,
                    "title": r.title,
                    "triggered_at": r.triggered_at.isoformat(),
                    "resolved_at": r.resolved_at.isoformat() if r.resolved_at else None
                }
                for r in records
            ]
    
    async def get_recent_alerts(self, hours: int = 1) -> List[Dict[str, Any]]:
        """Get alerts from the last N hours"""
        from_time = datetime.utcnow() - timedelta(hours=hours)
        return await self.get_alerts_history(from_time=from_time, limit=1000)
    
    # Rule evaluation tracking
    
    async def save_evaluation(
        self,
        rule_id: str,
        sa_id: Optional[str],
        log_count: int,
        triggered: bool,
        alert_id: Optional[str] = None
    ) -> None:
        """Save rule evaluation record"""
        record = RuleEvaluationRecord(
            rule_id=rule_id,
            sa_id=sa_id,
            log_count=log_count,
            triggered=triggered,
            alert_id=alert_id
        )
        
        async with self.session() as session:
            session.add(record)


# Global database instance
_database: Optional[Database] = None


async def get_database() -> Database:
    """Get or create database instance"""
    global _database
    if _database is None:
        _database = Database()
        await _database.init()
    return _database
