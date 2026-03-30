"""
FastAPI Application

Provides REST API for monitoring and management.
"""

from datetime import datetime
from typing import Optional, List, Dict
from contextlib import asynccontextmanager
import asyncio

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import structlog

from ..config import get_settings
from ..models import Alert, AlertStatus, AlertSeverity
from ..storage import get_database, get_cache
from ..core import DatadogPoller, RuleAnalyzer, Alerter

logger = structlog.get_logger(__name__)

# Global instances
_poller: Optional[DatadogPoller] = None
_analyzer: Optional[RuleAnalyzer] = None
_alerter: Optional[Alerter] = None
_test_notification_last_sent: Dict[str, datetime] = {}
_test_notification_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager"""
    global _poller, _analyzer, _alerter
    
    logger.info("application_starting")
    
    # Initialize components
    db = await get_database()
    cache = await get_cache()
    
    _poller = DatadogPoller()
    _analyzer = RuleAnalyzer(_poller, cache)
    _alerter = Alerter()
    
    # Load merchants config
    from ..config_loader import load_config
    try:
        config = load_config()
        _analyzer.load_merchants(config.merchants)
        logger.info("api_merchants_loaded", count=len(config.merchants))
    except Exception as e:
        logger.warning("api_merchants_load_failed", error=str(e))
    
    logger.info("application_ready")
    
    yield
    
    # Cleanup
    logger.info("application_stopping")
    
    if _poller:
        await _poller.close()
    if _alerter:
        await _alerter.close()
    
    db = await get_database()
    await db.close()
    
    cache = await get_cache()
    await cache.close()
    
    logger.info("application_stopped")


def create_app() -> FastAPI:
    """Create FastAPI application"""
    
    app = FastAPI(
        title="DD Alerting API",
        description="Datadog-based alerting system for payment processing",
        version="0.1.0",
        lifespan=lifespan
    )
    
    # CORS
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    return app


app = create_app()


# ============================================================
# SCHEMAS
# ============================================================

class HealthResponse(BaseModel):
    status: str
    timestamp: str
    version: str
    components: dict


class AlertResponse(BaseModel):
    id: str
    rule_type: str
    sa_id: Optional[str]
    merchant_name: Optional[str]
    severity: str
    status: str
    title: str
    message: str
    triggered_at: str
    
    class Config:
        from_attributes = True


class AlertUpdateRequest(BaseModel):
    status: str
    comment: Optional[str] = None


class TrafficCheckRequest(BaseModel):
    sa_id: str
    timeframe_minutes: int = 15


class TrafficCheckResponse(BaseModel):
    sa_id: str
    has_traffic: bool
    log_count: int
    timeframe_minutes: int
    checked_at: str


class RunRulesResponse(BaseModel):
    triggered: int
    alerts: List[AlertResponse]


class NotificationTestRequest(BaseModel):
    channel: str  # slack, telegram, clickup
    message: Optional[str] = None


# ============================================================
# ROUTES
# ============================================================

@app.get("/help")
async def get_help():
    """
    📚 Help - list all available commands and endpoints.
    """
    settings = get_settings()
    base_url = settings.api_base_url
    
    return {
        "title": "DD Alerting API Help",
        "description": "Monitoring and alerting system for payment processing",
        "commands": {
            "dashboard": {
                "url": f"{base_url}/dashboard",
                "method": "GET",
                "description": "📈 Full system overview - merchants, alerts, conversion"
            },
            "merchants_check": {
                "url": f"{base_url}/merchants/check-all",
                "method": "GET",
                "description": "🔍 Check traffic for ALL merchants right now"
            },
            "merchant_details": {
                "url": f"{base_url}/merchants/{{name}}",
                "method": "GET",
                "description": "📊 Get detailed info about specific merchant"
            },
            "heartbeat": {
                "url": f"{base_url}/heartbeat",
                "method": "POST",
                "description": "💓 Send heartbeat status to Telegram"
            },
            "hourly_report": {
                "url": f"{base_url}/report/hourly",
                "method": "POST",
                "description": "📊 Send hourly traffic report to Telegram"
            },
            "health": {
                "url": f"{base_url}/health",
                "method": "GET",
                "description": "🏥 Service health check"
            },
            "alerts": {
                "url": f"{base_url}/alerts",
                "method": "GET",
                "description": "🚨 List all active alerts"
            },
            "stats": {
                "url": f"{base_url}/stats",
                "method": "GET",
                "description": "📈 System statistics"
            },
            "test_notification": {
                "url": f"{base_url}/test/notification",
                "method": "POST",
                "description": "🧪 Test notification channel",
                "body": {"channel": "telegram", "message": "Test message"}
            }
        },
        "quick_links": {
            "Dashboard": f"{base_url}/dashboard",
            "Check All Merchants": f"{base_url}/merchants/check-all",
            "Health": f"{base_url}/health",
            "API Docs": f"{base_url}/docs"
        }
    }


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Health check endpoint"""
    settings = get_settings()
    
    components = {
        "database": "ok",
        "cache": "ok",
        "poller": "ok" if _poller else "not_initialized",
        "alerter": "ok" if _alerter else "not_initialized"
    }
    
    # Check database
    try:
        db = await get_database()
        await db.get_active_alerts(limit=1)
    except Exception as e:
        components["database"] = f"error: {str(e)}"
    
    # Check cache
    try:
        cache = await get_cache()
        await cache.is_in_cooldown("health_check")
    except Exception as e:
        components["cache"] = f"error: {str(e)}"
    
    overall = "healthy" if all(v == "ok" for v in components.values()) else "degraded"
    
    return HealthResponse(
        status=overall,
        timestamp=datetime.utcnow().isoformat(),
        version="0.1.0",
        components=components
    )


@app.get("/alerts", response_model=List[AlertResponse])
async def list_alerts(
    status: Optional[str] = Query(None, description="Filter by status"),
    sa_id: Optional[str] = Query(None, description="Filter by SA ID"),
    limit: int = Query(100, le=1000)
):
    """List alerts"""
    db = await get_database()
    alerts = await db.get_active_alerts(sa_id=sa_id, limit=limit)
    
    return [
        AlertResponse(
            id=a.id,
            rule_type=a.rule_type,
            sa_id=a.sa_id,
            merchant_name=a.merchant_name,
            severity=a.severity.value,
            status=a.status.value,
            title=a.title,
            message=a.message,
            triggered_at=a.triggered_at.isoformat()
        )
        for a in alerts
    ]


@app.get("/alerts/{alert_id}", response_model=AlertResponse)
async def get_alert(alert_id: str):
    """Get alert by ID"""
    db = await get_database()
    alert = await db.get_alert(alert_id)
    
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")
    
    return AlertResponse(
        id=alert.id,
        rule_type=alert.rule_type,
        sa_id=alert.sa_id,
        merchant_name=alert.merchant_name,
        severity=alert.severity.value,
        status=alert.status.value,
        title=alert.title,
        message=alert.message,
        triggered_at=alert.triggered_at.isoformat()
    )


@app.patch("/alerts/{alert_id}")
async def update_alert(alert_id: str, request: AlertUpdateRequest):
    """Update alert status"""
    db = await get_database()
    
    try:
        status = AlertStatus(request.status)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Invalid status: {request.status}")
    
    success = await db.update_alert_status(alert_id, status)
    
    if not success:
        raise HTTPException(status_code=404, detail="Alert not found")
    
    return {"status": "updated", "alert_id": alert_id, "new_status": request.status}


@app.post("/alerts/{alert_id}/acknowledge")
async def acknowledge_alert(alert_id: str):
    """Acknowledge an alert"""
    db = await get_database()
    
    success = await db.update_alert_status(alert_id, AlertStatus.ACKNOWLEDGED)
    
    if not success:
        raise HTTPException(status_code=404, detail="Alert not found")
    
    return {"status": "acknowledged", "alert_id": alert_id}


@app.post("/alerts/{alert_id}/resolve")
async def resolve_alert(alert_id: str):
    """Resolve an alert"""
    db = await get_database()
    
    success = await db.update_alert_status(alert_id, AlertStatus.RESOLVED)
    
    if not success:
        raise HTTPException(status_code=404, detail="Alert not found")
    
    return {"status": "resolved", "alert_id": alert_id}


@app.post("/check/traffic", response_model=TrafficCheckResponse)
async def check_traffic(request: TrafficCheckRequest):
    """Check traffic for a specific SA"""
    if not _poller:
        raise HTTPException(status_code=503, detail="Poller not initialized")
    
    result = await _poller.check_traffic(
        request.sa_id,
        request.timeframe_minutes
    )
    
    return TrafficCheckResponse(
        sa_id=result["sa_id"],
        has_traffic=result["has_traffic"],
        log_count=result["log_count"],
        timeframe_minutes=result["timeframe_minutes"],
        checked_at=result["checked_at"]
    )


@app.post("/run/rules", response_model=RunRulesResponse)
async def run_rules(background_tasks: BackgroundTasks):
    """Manually trigger rules evaluation"""
    if not _analyzer or not _alerter:
        raise HTTPException(status_code=503, detail="System not initialized")
    
    # Run rules
    alerts = await _analyzer.run_all_rules()
    
    # Save and send notifications in background
    db = await get_database()
    
    for alert in alerts:
        await db.save_alert(alert)
        background_tasks.add_task(_alerter.send_alert, alert)
    
    return RunRulesResponse(
        triggered=len(alerts),
        alerts=[
            AlertResponse(
                id=a.id,
                rule_type=a.rule_type,
                sa_id=a.sa_id,
                merchant_name=a.merchant_name,
                severity=a.severity.value,
                status=a.status.value,
                title=a.title,
                message=a.message,
                triggered_at=a.triggered_at.isoformat()
            )
            for a in alerts
        ]
    )


@app.post("/test/notification")
async def test_notification(
    request: NotificationTestRequest,
    http_request: Request,
    x_webhook_token: Optional[str] = Header(default=None, alias="X-Webhook-Token")
):
    """Test notification channel"""
    if not _alerter:
        raise HTTPException(status_code=503, detail="Alerter not initialized")

    settings = get_settings()

    # Optional shared-secret guard for external webhook integrations
    if settings.api_webhook_token and x_webhook_token != settings.api_webhook_token:
        logger.warning(
            "test_notification_unauthorized",
            client=str(http_request.client.host if http_request.client else "unknown")
        )
        raise HTTPException(status_code=401, detail="Invalid webhook token")

    # Dedupe repeated identical events to avoid monitor/webhook spam storms
    normalized_message = (request.message or "This is a test alert from DD Alerting system.").strip()
    dedupe_key = f"{request.channel.lower()}::{normalized_message[:200]}"
    now = datetime.now()
    min_interval = max(1, int(settings.test_notification_min_interval_seconds))

    async with _test_notification_lock:
        last_sent = _test_notification_last_sent.get(dedupe_key)
        if last_sent is not None:
            elapsed = (now - last_sent).total_seconds()
            if elapsed < min_interval:
                logger.info(
                    "test_notification_skipped_by_cooldown",
                    channel=request.channel,
                    elapsed_seconds=elapsed,
                    min_interval=min_interval
                )
                return {
                    "status": "skipped",
                    "reason": "cooldown",
                    "channel": request.channel,
                    "retry_after_seconds": int(min_interval - elapsed)
                }
    
    # Ensure requested channel is configured
    available = _alerter.get_available_channels() if _alerter else []
    available_lc = [c.lower() for c in available]
    if request.channel.lower() not in available_lc:
        logger.warning("test_notification_channel_not_configured", requested=request.channel, available=available)
        raise HTTPException(status_code=400, detail=f"Channel not configured. Available: {available}")

    # Create test alert
    test_alert = Alert(
        rule_id="test",
        rule_type="test",
        severity=AlertSeverity.INFO,
        title="Test Alert",
        message=normalized_message,
        tags=["test"]
    )
    
    # Send to specified channel
    results = await _alerter.send_alert(test_alert, [request.channel])

    # Normalize result key lookup (channels may be returned as configured names)
    result_success = False
    for k, v in results.items():
        if k.lower() == request.channel.lower():
            result_success = bool(v)
            break

    if not result_success:
        logger.error("test_notification_failed", channel=request.channel, results=results)
        raise HTTPException(status_code=500, detail={"error": f"Failed to send to {request.channel}", "results": results})

    async with _test_notification_lock:
        _test_notification_last_sent[dedupe_key] = now
    
    return {"status": "sent", "channel": request.channel}


@app.get("/stats")
async def get_stats():
    """Get system statistics"""
    db = await get_database()
    
    active_alerts = await db.get_active_alerts(limit=1000)
    
    # Count by severity
    by_severity = {}
    for alert in active_alerts:
        sev = alert.severity.value
        by_severity[sev] = by_severity.get(sev, 0) + 1
    
    # Count by rule type
    by_type = {}
    for alert in active_alerts:
        rt = alert.rule_type
        by_type[rt] = by_type.get(rt, 0) + 1
    
    return {
        "active_alerts": len(active_alerts),
        "by_severity": by_severity,
        "by_rule_type": by_type,
        "available_channels": _alerter.get_available_channels() if _alerter else []
    }


@app.get("/merchants")
async def list_merchants():
    """List configured merchants"""
    if not _analyzer:
        raise HTTPException(status_code=503, detail="System not initialized")
    
    return [
        {
            "sa_id": m.sa_id,
            "name": m.name,
            "priority": m.priority.value,
            "enabled": m.enabled,
            "alerts_configured": len(m.alerts)
        }
        for m in _analyzer._merchants.values()
    ]


# Callback for hourly report
_hourly_report_callback = None

def set_hourly_report_callback(callback):
    """Set callback for hourly report trigger"""
    global _hourly_report_callback
    _hourly_report_callback = callback


@app.post("/report/hourly")
async def trigger_hourly_report():
    """Manually trigger hourly report"""
    if not _hourly_report_callback:
        raise HTTPException(status_code=503, detail="Hourly report not configured")
    
    try:
        await _hourly_report_callback()
        return {"status": "sent", "message": "Hourly report triggered"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Callback for heartbeat
_heartbeat_callback = None

def set_heartbeat_callback(callback):
    """Set callback for heartbeat trigger"""
    global _heartbeat_callback
    _heartbeat_callback = callback


@app.post("/heartbeat")
async def trigger_heartbeat():
    """Manually trigger heartbeat - check all merchants status"""
    if not _heartbeat_callback:
        raise HTTPException(status_code=503, detail="Heartbeat not configured")
    
    try:
        await _heartbeat_callback()
        return {"status": "sent", "message": "Heartbeat triggered"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/merchants/check-all")
async def check_all_merchants():
    """
    🔍 Check traffic for ALL merchants right now.
    Returns current status of each merchant.
    """
    import asyncio
    
    if not _analyzer or not _poller:
        raise HTTPException(status_code=503, detail="System not initialized")
    
    merchants = list(_analyzer._merchants.values())
    results = []
    
    for i, merchant in enumerate(merchants):
        # Rate limiting between requests
        if i > 0:
            await asyncio.sleep(0.3)
        
        try:
            logs = await _poller.search_logs(
                query=merchant.get_query(),
                from_time="now-5m",
                to_time="now",
                limit=10
            )
            has_traffic = len(logs) > 0
            log_count = len(logs)
            status = "✅ OK" if has_traffic else "⚠️ No traffic"
            error = None
        except Exception as e:
            has_traffic = False
            log_count = 0
            status = "❌ Error"
            error = str(e)[:100]
        
        results.append({
            "name": merchant.name,
            "identifier": merchant.get_identifier(),
            "has_traffic": has_traffic,
            "log_count": log_count,
            "status": status,
            "error": error
        })
    
    ok_count = sum(1 for r in results if r["has_traffic"])
    
    return {
        "checked_at": datetime.utcnow().isoformat(),
        "total_merchants": len(results),
        "with_traffic": ok_count,
        "without_traffic": len(results) - ok_count,
        "merchants": results
    }


@app.get("/merchants/{name}")
async def get_merchant_details(name: str):
    """
    📊 Get detailed info about specific merchant by name.
    """
    import asyncio
    
    if not _analyzer or not _poller:
        raise HTTPException(status_code=503, detail="System not initialized")
    
    # Find merchant by name (case-insensitive)
    merchant = None
    for m in _analyzer._merchants.values():
        if m.name.lower() == name.lower():
            merchant = m
            break
    
    if not merchant:
        raise HTTPException(status_code=404, detail=f"Merchant '{name}' not found")
    
    # Check traffic for different periods
    periods = [
        ("1m", "now-1m"),
        ("5m", "now-5m"),
        ("15m", "now-15m"),
        ("1h", "now-1h"),
    ]
    
    traffic_stats = {}
    for period_name, from_time in periods:
        await asyncio.sleep(0.2)  # Rate limiting
        try:
            logs = await _poller.search_logs(
                query=merchant.get_query(),
                from_time=from_time,
                to_time="now",
                limit=1000
            )
            traffic_stats[period_name] = len(logs)
        except Exception as e:
            traffic_stats[period_name] = f"error: {str(e)[:50]}"
    
    # Get recent alerts for this merchant
    db = await get_database()
    alerts = await db.get_active_alerts(sa_id=merchant.get_identifier(), limit=10)
    
    return {
        "name": merchant.name,
        "sa_id": merchant.get_identifier(),
        "priority": merchant.priority.value,
        "enabled": merchant.enabled,
        "alerts_configured": len(merchant.alerts),
        "alert_configs": [
            {"type": a.type, "timeframe": a.timeframe, "day_timeframe": a.day_timeframe, "night_timeframe": a.night_timeframe}
            for a in merchant.alerts
        ],
        "traffic": traffic_stats,
        "recent_alerts": [
            {
                "id": a.id,
                "title": a.title,
                "severity": a.severity.value,
                "status": a.status.value,
                "triggered_at": a.triggered_at.isoformat()
            }
            for a in alerts
        ],
        "checked_at": datetime.utcnow().isoformat()
    }


@app.get("/dashboard")
async def get_dashboard():
    """
    📈 Full system dashboard - overview of everything.
    """
    import asyncio
    from datetime import timedelta, timezone
    
    if not _analyzer or not _poller:
        raise HTTPException(status_code=503, detail="System not initialized")
    
    msk_tz = timezone(timedelta(hours=3))
    now_msk = datetime.now(msk_tz)
    is_day = 9 <= now_msk.hour < 21
    
    # Get merchants status
    merchants = list(_analyzer._merchants.values())
    merchant_statuses = []
    
    for i, merchant in enumerate(merchants):
        if i > 0:
            await asyncio.sleep(0.2)
        
        try:
            logs = await _poller.search_logs(
                query=merchant.get_query(),
                from_time="now-5m",
                to_time="now",
                limit=10
            )
            has_traffic = len(logs) > 0
            log_count = len(logs)
        except Exception:
            has_traffic = False
            log_count = 0
        
        merchant_statuses.append({
            "name": merchant.name,
            "status": "✅" if has_traffic else "⚠️",
            "logs_5m": log_count
        })
    
    # Get alerts stats
    db = await get_database()
    active_alerts = await db.get_active_alerts(limit=100)
    recent_alerts = await db.get_recent_alerts(hours=1)
    
    # Get global conversion (if available)
    global_conversion = None
    try:
        await asyncio.sleep(0.3)
        success_logs = await _poller.search_logs(
            query="service:partner-* AND (CAPTURED OR DEPOSITED OR COMPLETED)",
            from_time="now-1h",
            to_time="now",
            limit=1000
        )
        await asyncio.sleep(0.3)
        failed_logs = await _poller.search_logs(
            query="service:partner-* AND (DECLINED OR FAILED OR EXPIRED)",
            from_time="now-1h",
            to_time="now",
            limit=1000
        )
        total = len(success_logs) + len(failed_logs)
        if total > 0:
            global_conversion = {
                "success": len(success_logs),
                "failed": len(failed_logs),
                "total": total,
                "rate": round(len(success_logs) / total * 100, 1)
            }
    except Exception:
        pass
    
    return {
        "time": {
            "utc": datetime.utcnow().isoformat(),
            "msk": now_msk.strftime("%Y-%m-%d %H:%M:%S"),
            "period": "DAY" if is_day else "NIGHT",
            "threshold": "5min" if is_day else "10min"
        },
        "merchants": {
            "total": len(merchants),
            "with_traffic": sum(1 for m in merchant_statuses if m["status"] == "✅"),
            "details": merchant_statuses
        },
        "alerts": {
            "active": len(active_alerts),
            "last_hour": len(recent_alerts) if recent_alerts else 0
        },
        "conversion_1h": global_conversion,
        "system": {
            "poller": "ok" if _poller else "error",
            "analyzer": "ok" if _analyzer else "error",
            "alerter": "ok" if _alerter else "error"
        }
    }


# ============================================================
# AI ANALYTICS ENDPOINTS
# ============================================================

# Global AI components (initialized lazily)
_ai_client = None
_log_store = None
_log_analyzer = None


async def get_ai_analyzer():
    """Get or create AI analyzer instance"""
    global _ai_client, _log_store, _log_analyzer
    
    if _log_analyzer is None:
        from ..analytics import AIClient, LogStore, LogAnalyzer
        settings = get_settings()
        
        _ai_client = AIClient(
            lm_studio_url=settings.lm_studio_url,
            openrouter_key=settings.openrouter_api_key,
            openrouter_model=settings.openrouter_model,
            prefer_local=settings.ai_prefer_local
        )
        
        _log_store = LogStore(
            retention_hours=settings.log_retention_hours
        )
        await _log_store.init()
        
        _log_analyzer = LogAnalyzer(_ai_client, _log_store)
        logger.info("ai_analyzer_initialized")
    
    return _log_analyzer


class AnalyzeRequest(BaseModel):
    """Request for AI analysis"""
    type: str = "summary"  # summary, anomaly, troubleshoot, pattern
    sa_id: Optional[str] = None
    service: Optional[str] = None
    hours: int = 1
    description: Optional[str] = None  # For troubleshoot
    use_cache: bool = True


class AnalyzeResponse(BaseModel):
    """AI analysis response"""
    type: str
    result: str
    cached: bool
    log_count: Optional[int] = None
    params: dict


@app.post("/analyze", response_model=AnalyzeResponse)
async def analyze_logs(request: AnalyzeRequest):
    """
    🤖 AI-powered log analysis.
    
    Types:
    - summary: Quick overview of recent logs
    - anomaly: Detect unusual patterns
    - troubleshoot: Diagnose a problem (include description)
    - pattern: Find recurring patterns
    """
    analyzer = await get_ai_analyzer()
    
    if request.type == "troubleshoot" and request.description:
        result = await analyzer.troubleshoot(
            description=request.description,
            sa_id=request.sa_id,
            service=request.service,
            hours=request.hours
        )
        return AnalyzeResponse(
            type="troubleshoot",
            result=result,
            cached=False,
            params={"description": request.description[:100]}
        )
    
    result = await analyzer.analyze_logs(
        analysis_type=request.type,
        sa_id=request.sa_id,
        service=request.service,
        hours=request.hours,
        use_cache=request.use_cache
    )
    
    return AnalyzeResponse(
        type=result.get("type", request.type),
        result=result.get("result", "Ошибка анализа"),
        cached=result.get("cached", False),
        log_count=result.get("log_count"),
        params=result.get("params", {})
    )


@app.get("/analyze/status")
async def get_ai_status():
    """
    📊 AI analyzer status - check LM Studio and OpenRouter availability.
    """
    analyzer = await get_ai_analyzer()
    return await analyzer.get_status()


@app.get("/logs/stored")
async def get_stored_logs(
    sa_id: Optional[str] = Query(None),
    service: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    hours: int = Query(24, le=168),
    limit: int = Query(100, le=1000)
):
    """
    📋 Get locally stored logs for analysis.
    """
    analyzer = await get_ai_analyzer()
    logs = await analyzer.store.get_logs(
        sa_id=sa_id,
        service=service,
        status=status,
        hours=hours,
        limit=limit
    )
    
    return {
        "count": len(logs),
        "filters": {"sa_id": sa_id, "service": service, "status": status, "hours": hours},
        "logs": logs
    }


@app.get("/logs/summary")
async def get_logs_summary(hours: int = Query(24, le=168)):
    """
    📈 Get summary statistics for stored logs.
    """
    analyzer = await get_ai_analyzer()
    return await analyzer.store.get_log_summary(hours=hours)


@app.post("/logs/store")
async def store_logs_from_datadog(
    query: str = Query(..., description="Datadog query"),
    hours: int = Query(1, le=24)
):
    """
    💾 Fetch and store logs from Datadog for later analysis.
    """
    if not _poller:
        raise HTTPException(status_code=503, detail="Poller not initialized")
    
    analyzer = await get_ai_analyzer()
    
    # Fetch from Datadog
    logs = await _poller.search_logs(
        query=query,
        from_time=f"now-{hours}h",
        to_time="now",
        limit=500
    )
    
    if not logs:
        return {"stored": 0, "message": "No logs found matching query"}
    
    # Store locally
    stored = await analyzer.store.store_logs(logs)
    
    return {
        "fetched": len(logs),
        "stored": stored,
        "query": query,
        "hours": hours
    }


@app.post("/logs/cleanup")
async def cleanup_old_logs():
    """
    🧹 Clean up old logs beyond retention period.
    """
    analyzer = await get_ai_analyzer()
    deleted = await analyzer.store.cleanup_old_logs()
    
    return {"deleted": deleted}
