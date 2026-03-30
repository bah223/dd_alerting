"""
DD Alerting - Main Entry Point

Starts the alerting system with:
- Background poller (APScheduler)
- FastAPI server
"""

import asyncio
import signal
import sys
import uuid
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

import structlog
import uvicorn
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger

from .config import get_settings
from .core import DatadogPoller, RuleAnalyzer, Alerter
from .storage import get_database, get_cache
from .api import app, set_hourly_report_callback, set_heartbeat_callback
from .config_loader import load_config
from .models import Alert, AlertSeverity, AlertStatus

# Configure stdlib logging first (required for structlog.stdlib)
logging.basicConfig(
    format="%(message)s",
    stream=sys.stdout,
    level=logging.INFO,
)

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer()
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger(__name__)


class AlertingService:
    """Main alerting service"""
    
    def __init__(self):
        self.settings = get_settings()
        self.scheduler: Optional[AsyncIOScheduler] = None
        self.poller: Optional[DatadogPoller] = None
        self.analyzer: Optional[RuleAnalyzer] = None
        self.alerter: Optional[Alerter] = None
        self._running = False
        self._last_merchant_check = {}  # {sa_id: timestamp_float}
        self._merchant_status_cache = {}  # {sa_id: {status, count, timestamp}}
        self._provider_status_cache = {}  # {service_name: {status, count, timestamp}}
        self._last_normal_check = None  # Last time normal merchants were checked
        self._normal_check_interval = 30 * 60  # 30 minutes in seconds
        self._last_provider_check = None  # Last time providers were checked
        self._provider_appearance_state = {}  # {service_name: {has_traffic, count, timestamp}}
        self._provider_appearance_check_cache = {}  # {service_name: last_check_ts}
        self._error_log_cache = {}  # {timestamp: {total, by_service, ...}} - cache for error logs
        self._last_error_check = None  # Last time error logs were checked
        self._error_alert_cooldown = {}  # {service: last_alert_time} - cooldown for error alerts
        self._active_dd_monitors = set()  # {monitor_id}
    
    @property
    def help_footer(self) -> str:
        """Footer with help link for messages"""
        base_url = self.settings.api_base_url
        return f"\n\n📚 [Dashboard]({base_url}/dashboard) | [Help]({base_url}/help) | [Docs]({base_url}/docs)"
    
    async def init(self) -> None:
        """Initialize all components"""
        logger.info("initializing_service")
        
        # Initialize storage
        db = await get_database()
        cache = await get_cache()
        
        # Initialize core components
        self.poller = DatadogPoller()
        self.analyzer = RuleAnalyzer(self.poller, cache)
        self.alerter = Alerter()
        
        # Load configuration
        await self._load_config()
        
        # Initialize scheduler - master job 
        self.scheduler = AsyncIOScheduler()
        self.scheduler.add_job(
            self._scheduled_checks_job,
            trigger=IntervalTrigger(seconds=60),  # Check intervals every 1 minute
            id="scheduled_checks_job",
            name="Scheduled Merchant Checks",
            replace_existing=True
        )
        
        logger.info("service_initialized")
    
    async def _load_config(self) -> None:
        """Load rules, merchants, and providers from config files"""
        try:
            config = load_config("rules_config")
            
            if config.rules:
                self.analyzer.load_rules(config.rules)
                logger.info("rules_loaded", count=len(config.rules))
            
            if config.merchants:
                self.analyzer.load_merchants(config.merchants)
                logger.info("merchants_loaded", count=len(config.merchants))
            
            if config.providers:
                self.analyzer.load_providers(config.providers)
                logger.info("providers_loaded", count=len(config.providers))
                
        except FileNotFoundError:
            logger.warning("config_files_not_found", path="rules_config")
        except Exception as e:
            logger.error("config_load_error", error=str(e))
    
    async def _polling_job(self) -> None:
        """Scheduled polling job (legacy - runs all rules)"""
        if not self._running:
            return
        
        try:
            logger.debug("polling_job_started")
            
            # Run all rules
            alerts = await self.analyzer.run_all_rules()
            
            if alerts:
                logger.info("alerts_triggered", count=len(alerts))
                
                # Save and notify
                db = await get_database()
                
                for alert in alerts:
                    await db.save_alert(alert)
                    
                    # Get notification channels from rule/merchant config
                    channels = alert.metadata.get("notify", None)
                    await self.alerter.send_alert(alert, channels)
            
            logger.debug("polling_job_completed", alerts=len(alerts))
            
        except Exception as e:
            logger.error("polling_job_error", error=str(e))
    
    def _parse_timeframe_to_seconds(self, timeframe: str) -> int:
        if timeframe.endswith('m'):
            return int(timeframe[:-1]) * 60
        elif timeframe.endswith('h'):
            return int(timeframe[:-1]) * 3600
        return int(timeframe)

    async def _scheduled_checks_job(self) -> None:
        """Scheduled check of all merchants based on tracking check_intervals."""
        if not self._running:
            return
        
        merchants = self.analyzer.get_all_merchants()
        if not merchants:
            logger.warning("no_merchants_configured")
            return
            
        now_ts = datetime.utcnow().timestamp()
        
        for merchant in merchants:
            interval_str = merchant.check_interval or "30m"
            interval_sec = self._parse_timeframe_to_seconds(interval_str)
            
            identifier = merchant.get_identifier()
            last_checked = self._last_merchant_check.get(identifier, 0)
            
            if now_ts - last_checked < interval_sec:
                continue
                
            self._last_merchant_check[identifier] = now_ts
            
            try:
                await self._run_merchant_checks(merchant)
            except Exception as e:
                logger.error("scheduled_merchant_check_error", sa_id=identifier, error=str(e)[:100])
                
            # Sleep slightly to avoid API rate limits when bursting requests
            await asyncio.sleep(1.0)
            
        # Providers appearance check can run on generic loop
        try:
            provider_alerts = await self._check_provider_appearance_alerts()
            if provider_alerts:
                db = await get_database()
                for alert in provider_alerts:
                    await db.save_alert(alert)
                    channels = alert.metadata.get("notify", None)
                    await self.alerter.send_alert(alert, channels)
        except Exception as e:
            logger.error("provider_appearance_job_error", error=str(e))
            
        # Error logs alert handling 
        try:
            error_alert = await self._check_log_errors()
            if error_alert:
                db = await get_database()
                await db.save_alert(error_alert)
                channels = error_alert.metadata.get("notify", None)
                await self.alerter.send_alert(error_alert, channels)
        except Exception as e:
            logger.error("error_log_job_error", error=str(e))

        # Check datadog monitors job
        await self._check_datadog_monitors()
            
    async def _run_merchant_checks(self, merchant) -> None:
        """Runs checks for a specific merchant."""
        try:
            # Get MSK time for logging
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            is_day = 9 <= now_msk.hour < 21
            
            logger.info(
                "checking_merchant",
                sa_id=merchant.sa_id,
                name=merchant.name,
                msk_time=now_msk.strftime("%H:%M"),
                period="day" if is_day else "night"
            )
            
            # Collect all alerts for this merchant
            alerts = []
            
            # Check no_traffic
            no_traffic_alert = await self._check_merchant_traffic(merchant)
            if no_traffic_alert:
                alerts.append(no_traffic_alert)
            
            # Update merchant status cache (for heartbeat display)
            identifier = merchant.get_identifier()
            try:
                cache_count = await self.poller.aggregate_count_logs(
                    query=merchant.get_query(),
                    from_time="now-5m",
                    to_time="now"
                )
                self._merchant_status_cache[identifier] = {
                    "name": merchant.name,
                    "status": "🟢" if cache_count >= 10 else ("🟡" if cache_count >= 1 else "⚪"),
                    "count": cache_count,
                    "count_exceeded": False,
                    "has_traffic": cache_count > 0,
                    "timestamp": now_msk.isoformat()
                }
            except Exception as cache_err:
                logger.warning("cache_update_api_error", merchant=merchant.name, error=str(cache_err)[:50])
                self._merchant_status_cache[identifier] = {
                    "name": merchant.name,
                    "status": "⚠️",
                    "count": 0,
                    "error": "API error",
                    "timestamp": now_msk.isoformat()
                }
            
            # Check traffic_change
            traffic_change_alert = await self._check_merchant_traffic_change(merchant)
            if traffic_change_alert:
                alerts.append(traffic_change_alert)
            
            # Process all alerts
            if alerts:
                db = await get_database()
                for alert in alerts:
                    target_identifier = alert.service or alert.sa_id or merchant.sa_id
                    target_name = alert.merchant_name or merchant.name
                    logger.info(
                        "alert_triggered",
                        sa_id=target_identifier,
                        name=target_name,
                        alert_type=alert.rule_type,
                        alert_id=alert.id[:8]
                    )
                    
                    await db.save_alert(alert)
                    channels = alert.metadata.get("notify") or merchant.notify_default
                    await self.alerter.send_alert(alert, channels)
            else:
                logger.debug(
                    "merchant_ok",
                    sa_id=merchant.sa_id,
                    name=merchant.name
                )
                
        except Exception as e:
            logger.error(
                "merchant_check_error",
                sa_id=merchant.sa_id,
                name=merchant.name,
                error=str(e)
            )
            # Update cache with error
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            identifier = merchant.get_identifier()
            self._merchant_status_cache[identifier] = {
                "name": merchant.name,
                "status": "❌",
                "count": 0,
                "error": str(e)[:30],
                "timestamp": now_msk.isoformat()
            }

    async def _check_datadog_monitors(self) -> None:
        """Fetch triggered Datadog monitors and alert if new."""
        if not hasattr(self.poller, "get_alerting_monitors"):
            return
            
        try:
            monitors = await self.poller.get_alerting_monitors()
            current_active = {m.get("id") for m in monitors if m.get("id")}
            
            # Detect new monitors
            new_alerts = current_active - self._active_dd_monitors
            resolved = self._active_dd_monitors - current_active
            
            self._active_dd_monitors = current_active
            
            if resolved:
               logger.info("dd_monitors_resolved", count=len(resolved))
               
            db = await get_database()
               
            for m in monitors:
                m_id = m.get("id")
                if m_id in new_alerts:
                    # Create Alert
                    name = m.get("name", f"Monitor {m_id}")
                    state = m.get("overall_state", "Unknown")
                    msg = m.get("message", "")
                    
                    clean_msg = "\n".join([line for line in msg.split("\n") if not line.strip().startswith("@")])
                    
                    severity = AlertSeverity.CRITICAL if state == "Alert" else AlertSeverity.WARNING
                    emoji = "🔴" if state == "Alert" else ("🟡" if state == "Warn" else "❔")
                    
                    alert = Alert(
                        id=f"monitor_{m_id}_{int(datetime.utcnow().timestamp())}",
                        rule_id=f"monitor_{m_id}",
                        rule_type="datadog_monitor",
                        sa_id=f"monitor_{m_id}",
                        merchant_name=f"DD Monitor: {name}",
                        severity=severity,
                        status=AlertStatus.ACTIVE,
                        title=f"{emoji} {state}: {name}",
                        message=f"**APM / Monitor Triggered**\n\n**State:** {state}\n**Monitor:** {name}\n\n{clean_msg}",
                        query="",
                        log_count=0,
                        tags=["monitor", state.lower()],
                        metadata={
                            "notify": ["telegram"],
                        },
                        triggered_at=datetime.utcnow()
                    )
                    
                    await db.save_alert(alert)
                    await self.alerter.send_alert(alert, ["telegram"])
                    logger.info("dd_monitor_alert_sent", monitor_id=m_id, name=name)
                    
        except Exception as e:
            logger.error("check_datadog_monitors_error", error=str(e)[:100])
    
    async def _check_merchant_traffic(self, merchant) -> Optional[Alert]:
        """
        Check traffic for a single merchant.
        Uses time-based thresholds (day/night MSK).
        """
        # Get no_traffic alert config
        alert_config = merchant.get_alert_config("no_traffic")
        if not alert_config or not alert_config.enabled:
            return None
        
        # Get current timeframe based on MSK time
        timeframe = alert_config.get_current_timeframe()
        
        # Build query for this merchant
        query = merchant.get_query()
        
        # Search logs
        try:
            logs = await self.poller.search_logs(
                query=query,
                from_time=f"now-{timeframe}",
                to_time="now",
                limit=1  # We only need to know if there's ANY traffic
            )
        except Exception as e:
            # API error - cannot determine traffic status, don't alert
            logger.warning(
                "traffic_check_api_error",
                merchant=merchant.name,
                error=str(e)[:100],
                note="Not alerting due to API error"
            )
            return None
        
        # If logs found - merchant has traffic, all good
        if logs:
            await self._resolve_active_no_traffic_alerts(merchant)
            return None
        
        # No traffic (confirmed by successful API call) - create alert
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        is_day = 9 <= now_msk.hour < 21
        
        identifier = merchant.get_identifier()
        active_no_traffic_alerts = await self._get_active_no_traffic_alerts(identifier)

        if active_no_traffic_alerts:
            logger.info(
                "no_traffic_alert_already_active",
                merchant=merchant.name,
                sa_id=identifier,
                active_count=len(active_no_traffic_alerts),
                timeframe=timeframe
            )
            return None
        
        alert = Alert(
            id=str(uuid.uuid4()),
            rule_id=f"no_traffic_{identifier}",
            rule_type="no_traffic",
            sa_id=identifier,
            merchant_name=merchant.name,
            severity=AlertSeverity(alert_config.severity or "critical"),
            status=AlertStatus.ACTIVE,
            title=f"🚨 No Traffic: {merchant.name}",
            message=(
                f"**No traffic detected for {merchant.name}**\n\n"
                f"• Identifier: `{identifier}`\n"
                f"• Period: {'Day' if is_day else 'Night'} ({now_msk.strftime('%H:%M')} MSK)\n"
                f"• Threshold: {timeframe}\n"
                f"• Query: `{query}`\n\n"
                f"_No logs found in the last {timeframe}_"
            ),
            query=query,
            log_count=0,
            tags=merchant.tags,
            metadata={
                "notify": alert_config.notify or merchant.notify_default,
                "timeframe": timeframe,
                "msk_time": now_msk.isoformat(),
                "is_day": is_day
            },
            triggered_at=datetime.utcnow()
        )
        
        return alert

    async def _get_active_no_traffic_alerts(self, identifier: str):
        """Get active no-traffic alerts for a merchant."""
        db = await get_database()
        active_alerts = await db.get_active_alerts(sa_id=identifier, limit=50)
        return [alert for alert in active_alerts if alert.rule_type == "no_traffic"]

    async def _resolve_active_no_traffic_alerts(self, merchant) -> None:
        """Resolve stale no-traffic alerts when traffic returns."""
        identifier = merchant.get_identifier()
        active_no_traffic_alerts = await self._get_active_no_traffic_alerts(identifier)

        if not active_no_traffic_alerts:
            return

        db = await get_database()
        resolved_count = 0

        for alert in active_no_traffic_alerts:
            if await db.update_alert_status(alert.id, AlertStatus.RESOLVED):
                resolved_count += 1

        if resolved_count > 0:
            logger.info(
                "no_traffic_alerts_resolved",
                merchant=merchant.name,
                sa_id=identifier,
                resolved_count=resolved_count
            )
    
    async def _check_merchant_traffic_change(self, merchant) -> Optional[Alert]:
        """
        Check traffic change (drop/spike) for a merchant.
        Compares current hour with previous hour.
        """
        # Get traffic_change alert config
        alert_config = merchant.get_alert_config("traffic_change")
        if not alert_config or not alert_config.enabled:
            return None
        
        # Check if alert is active at current time
        if not alert_config.is_active_now():
            logger.debug(
                "traffic_change_inactive",
                sa_id=merchant.sa_id,
                active_hours=f"{alert_config.active_hours_start}-{alert_config.active_hours_end}"
            )
            return None
        
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        
        # Build query for this merchant
        query = merchant.get_query()
        
        # Get compare window (default 1h)
        window = alert_config.compare_window or "1h"
        
        # Get count for current period (last hour)
        current_count = await self.poller.aggregate_count_logs(
            query=query,
            from_time=f"now-{window}",
            to_time="now"
        )
        
        # Get count for previous period (hour before last)
        # e.g., if window is 1h: from -2h to -1h
        previous_count = await self.poller.aggregate_count_logs(
            query=query,
            from_time=f"now-2{window[-1]}",  # 2h if window is 1h
            to_time=f"now-{window}"
        )
        
        # Calculate change
        if previous_count == 0:
            # Can't calculate percentage if no previous traffic
            logger.debug(
                "traffic_change_no_baseline",
                sa_id=merchant.sa_id,
                current=current_count
            )
            return None
        
        change_percent = ((current_count - previous_count) / previous_count) * 100
        threshold = alert_config.change_percent or 30
        direction = alert_config.direction or "drop"
        
        # Check if change exceeds threshold
        should_alert = False
        alert_direction = ""
        
        if direction in ["drop", "both"] and change_percent <= -threshold:
            should_alert = True
            alert_direction = "drop"
        elif direction in ["spike", "both"] and change_percent >= threshold:
            should_alert = True
            alert_direction = "spike"
        
        if not should_alert:
            logger.debug(
                "traffic_change_ok",
                sa_id=merchant.sa_id,
                current=current_count,
                previous=previous_count,
                change=f"{change_percent:+.1f}%"
            )
            return None
        
        # Create alert
        emoji = "📉" if alert_direction == "drop" else "📈"
        severity = AlertSeverity(alert_config.severity or "warning")
        identifier = merchant.get_identifier()
        
        alert = Alert(
            id=str(uuid.uuid4()),
            rule_id=f"traffic_change_{identifier}",
            rule_type="traffic_change",
            sa_id=identifier,
            merchant_name=merchant.name,
            severity=severity,
            status=AlertStatus.ACTIVE,
            title=f"{emoji} Traffic {alert_direction.upper()}: {merchant.name} ({change_percent:+.0f}%)",
            message=(
                f"**Traffic {alert_direction} detected for {merchant.name}**\n\n"
                f"• Identifier: `{identifier}`\n"
                f"• Time: {now_msk.strftime('%H:%M')} MSK\n"
                f"• Current hour: **{current_count}** logs\n"
                f"• Previous hour: **{previous_count}** logs\n"
                f"• Change: **{change_percent:+.1f}%**\n"
                f"• Threshold: {threshold}%\n"
                f"• Query: `{query}`\n\n"
                f"_Comparing last {window} vs previous {window}_"
            ),
            query=query,
            log_count=current_count,
            tags=merchant.tags,
            metadata={
                "notify": alert_config.notify or merchant.notify_default,
                "current_count": current_count,
                "previous_count": previous_count,
                "change_percent": change_percent,
                "direction": alert_direction,
                "threshold": threshold,
                "msk_time": now_msk.isoformat()
            },
            triggered_at=datetime.utcnow()
        )
        
        return alert

    async def _get_active_provider_appearance_alerts(self, provider) -> list:
        """Get active traffic-appeared alerts for a provider."""
        db = await get_database()
        active_alerts = await db.get_active_alerts(sa_id=provider.service_name, limit=50)
        return [alert for alert in active_alerts if alert.rule_type == "traffic_appeared"]

    async def _resolve_active_provider_appearance_alerts(self, provider) -> None:
        """Resolve traffic-appeared alerts when the provider goes quiet again."""
        active_alerts = await self._get_active_provider_appearance_alerts(provider)
        if not active_alerts:
            return

        db = await get_database()
        resolved_count = 0

        for alert in active_alerts:
            if await db.update_alert_status(alert.id, AlertStatus.RESOLVED):
                resolved_count += 1

        if resolved_count > 0:
            logger.info(
                "provider_appearance_alerts_resolved",
                provider=provider.name,
                service=provider.service_name,
                resolved_count=resolved_count
            )

    async def _check_provider_traffic_appeared(self, provider) -> Optional[Alert]:
        """Alert when traffic appears for dormant providers."""
        alert_config = provider.get_alert_config("traffic_appeared")
        if not alert_config or not alert_config.enabled:
            return None

        timeframe = alert_config.timeframe or "30m"
        now_ts = datetime.utcnow().timestamp()
        last_check_ts = self._provider_appearance_check_cache.get(provider.service_name)
        min_interval = self._parse_timeframe_to_seconds(timeframe)

        if last_check_ts and (now_ts - last_check_ts) < min_interval:
            return None

        self._provider_appearance_check_cache[provider.service_name] = now_ts

        query = provider.get_query()
        count = await self.poller.aggregate_count_logs(
            query=query,
            from_time=f"now-{timeframe}",
            to_time="now"
        )

        has_traffic = count > 0
        count_exceeded = False # Aggregate api count is accurate
        status = "🟢" if count >= 10 else ("🟡" if count >= 1 else "⚪")

        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        self._provider_status_cache[provider.service_name] = {
            "name": provider.name,
            "priority": "appearance",
            "status": status,
            "count": count,
            "count_exceeded": count_exceeded,
            "has_traffic": has_traffic,
            "timestamp": now_msk.isoformat(),
            "timeframe": f"now-{timeframe}"
        }

        previous_state = self._provider_appearance_state.get(provider.service_name)
        self._provider_appearance_state[provider.service_name] = {
            "has_traffic": has_traffic,
            "count": count,
            "timestamp": now_msk.isoformat()
        }

        if not has_traffic:
            await self._resolve_active_provider_appearance_alerts(provider)
            return None

        if previous_state is None:
            logger.info(
                "provider_appearance_baseline_initialized",
                provider=provider.name,
                service=provider.service_name,
                count=count,
                timeframe=timeframe
            )
            return None

        if previous_state.get("has_traffic"):
            return None

        active_alerts = await self._get_active_provider_appearance_alerts(provider)
        if active_alerts:
            return None

        count_display = f"{count}+" if count_exceeded else str(count)

        return Alert(
            id=str(uuid.uuid4()),
            rule_id=f"traffic_appeared_{provider.service_name}",
            rule_type="traffic_appeared",
            sa_id=provider.service_name,
            merchant_name=provider.name,
            service=provider.service_name,
            severity=AlertSeverity(alert_config.severity or "warning"),
            status=AlertStatus.ACTIVE,
            title=f"🔵 Traffic Appeared: {provider.name}",
            message=(
                f"**Traffic appeared for {provider.name}**\n\n"
                f"• Service: `{provider.service_name}`\n"
                f"• Time: {now_msk.strftime('%H:%M')} MSK\n"
                f"• Window: {timeframe}\n"
                f"• Logs found: **{count_display}**\n"
                f"• Query: `{query}`\n\n"
                f"_Previous check had no traffic; now logs are present._"
            ),
            query=query,
            log_count=count,
            tags=provider.tags + ["provider", "traffic_appeared"],
            metadata={
                "notify": alert_config.notify or ["telegram"],
                "timeframe": timeframe,
                "msk_time": now_msk.isoformat(),
                "count_exceeded": count_exceeded
            },
            triggered_at=datetime.utcnow()
        )

    async def _check_provider_appearance_alerts(self) -> list:
        """Check all providers that should alert on traffic appearance."""
        alerts = []
        providers = self.analyzer.get_all_providers()
        appearance_providers = [provider for provider in providers if provider.has_alert_type("traffic_appeared")]

        for index, provider in enumerate(appearance_providers):
            if index > 0:
                await asyncio.sleep(2.0)
            try:
                alert = await self._check_provider_traffic_appeared(provider)
                if alert:
                    alerts.append(alert)
            except Exception as error:
                logger.error(
                    "provider_appearance_check_error",
                    provider=provider.name,
                    service=provider.service_name,
                    error=str(error)
                )

        return alerts
    
    async def _check_log_errors(self) -> Optional[Alert]:
        """
        Check for error logs (status:error) in Datadog.
        Alerts when error count exceeds threshold.
        Uses cooldown to avoid alert spam.
        """
        if not self.settings.log_error_alert_enabled:
            return None
        
        # Check cooldown - only run every 5 minutes
        now = datetime.utcnow()
        if self._last_error_check:
            elapsed = (now - self._last_error_check).total_seconds()
            if elapsed < 300:  # 5 minutes cooldown
                return None
        
        self._last_error_check = now
        
        try:
            # Get error count from Datadog
            error_data = await self.poller.count_error_logs(
                from_time=f"now-{self.settings.log_error_check_window}",
                to_time="now",
                limit=1000
            )
            
            total_errors = error_data.get("total_errors", 0)
            by_service = error_data.get("by_service", {})
            sample_errors = error_data.get("sample_errors", [])
            
            # Update cache
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            self._error_log_cache = {
                "total": total_errors,
                "by_service": by_service,
                "samples": sample_errors,
                "timestamp": now_msk.isoformat(),
                "window": self.settings.log_error_check_window
            }
            
            logger.info(
                "error_log_check",
                total_errors=total_errors,
                services=len(by_service),
                window=self.settings.log_error_check_window
            )
            
            # Check if we need to alert
            critical_threshold = self.settings.log_error_critical_threshold
            warning_threshold = self.settings.log_error_warning_threshold
            
            if total_errors < warning_threshold:
                return None
            
            # Check cooldown for this alert level
            cooldown_key = "critical" if total_errors >= critical_threshold else "warning"
            last_alert = self._error_alert_cooldown.get(cooldown_key)
            if last_alert:
                elapsed = (now - last_alert).total_seconds()
                cooldown_time = 300 if cooldown_key == "critical" else 900  # 5m / 15m
                if elapsed < cooldown_time:
                    logger.debug("error_alert_cooldown", level=cooldown_key, elapsed=elapsed)
                    return None
            
            # Determine severity
            is_critical = total_errors >= critical_threshold
            severity = AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING
            
            # Build service breakdown
            service_lines = []
            sorted_services = sorted(by_service.items(), key=lambda x: x[1]["count"], reverse=True)[:10]
            for svc, data in sorted_services:
                count = data["count"]
                service_lines.append(f"• `{svc}`: **{count:,}** errors")
            
            # Build sample errors
            sample_lines = []
            for sample in sample_errors[:3]:
                msg = sample.get("message", "")[:150]
                svc = sample.get("service", "unknown")
                sample_lines.append(f"• [{svc}] {msg}")
            
            # Create alert
            emoji = "🔥" if is_critical else "⚠️"
            alert = Alert(
                id=str(uuid.uuid4()),
                rule_id="log_error_spike",
                rule_type="log_error_spike",
                sa_id=None,
                merchant_name=None,
                severity=severity,
                status=AlertStatus.ACTIVE,
                title=f"{emoji} LOG ERRORS: {total_errors:,} errors in {self.settings.log_error_check_window}",
                message=(
                    f"**{emoji} High Error Count in Logs**\n\n"
                    f"**Total Errors: {total_errors:,}**\n"
                    f"• Time window: {self.settings.log_error_check_window}\n"
                    f"• Threshold: {'CRITICAL' if is_critical else 'WARNING'} (>{critical_threshold if is_critical else warning_threshold})\n"
                    f"• Time: {now_msk.strftime('%H:%M:%S')} MSK\n\n"
                    f"**By Service:**\n" + "\n".join(service_lines) + "\n\n"
                    f"**Sample Errors:**\n" + "\n".join(sample_lines) + "\n\n"
                    f"_Query: status:error_"
                ),
                query="status:error",
                log_count=total_errors,
                tags=["log_errors", "system"],
                metadata={
                    "notify": ["telegram"],
                    "total_errors": total_errors,
                    "by_service": {k: v["count"] for k, v in by_service.items()},
                    "threshold_type": cooldown_key,
                    "msk_time": now_msk.isoformat()
                },
                triggered_at=datetime.utcnow()
            )
            
            # Set cooldown
            self._error_alert_cooldown[cooldown_key] = now
            
            logger.warning(
                "log_error_alert_triggered",
                total_errors=total_errors,
                severity=cooldown_key,
                top_service=sorted_services[0][0] if sorted_services else "none"
            )
            
            return alert
            
        except Exception as e:
            logger.error("log_error_check_failed", error=str(e))
            return None
    
    def _has_high_error_count(self) -> bool:
        """Check if current error count is above blocking threshold or hit API limit"""
        if not self._error_log_cache:
            return False
        # If we hit 1000 limit, assume it's high (could be millions!)
        if self._error_log_cache.get("exceeded", False):
            return True
        total = self._error_log_cache.get("total", 0)
        return total >= self.settings.log_error_block_ok_threshold

    def _format_alert_channels(self, channels) -> str:
        """Format alert channels for human-readable summaries."""
        if not channels:
            return "default"
        return ", ".join(channels)

    def _describe_merchant_alert(self, alert_config, default_channels) -> str:
        """Build a compact merchant alert description for startup messages."""
        if alert_config.type == "no_traffic":
            day_timeframe = alert_config.day_timeframe or alert_config.timeframe or "default"
            night_timeframe = alert_config.night_timeframe or alert_config.timeframe or day_timeframe
            threshold = day_timeframe if day_timeframe == night_timeframe else f"{day_timeframe}/{night_timeframe}"
            return (
                f"{alert_config.type} {threshold} -> "
                f"{self._format_alert_channels(alert_config.notify or default_channels)}"
            )

        if alert_config.type == "traffic_change":
            return (
                f"{alert_config.type} +/-{alert_config.change_percent or 30}%/{alert_config.compare_window or '1h'} -> "
                f"{self._format_alert_channels(alert_config.notify or default_channels)}"
            )

        timeframe = alert_config.timeframe or "default"
        return (
            f"{alert_config.type} {timeframe} -> "
            f"{self._format_alert_channels(alert_config.notify or default_channels)}"
        )

    def _describe_provider_alert(self, alert_config) -> str:
        """Build a compact provider alert description for startup messages."""
        if alert_config.type == "traffic_appeared":
            return (
                f"traffic appeared {alert_config.timeframe or 'default'} -> "
                f"{self._format_alert_channels(alert_config.notify or ['telegram'])}"
            )

        if alert_config.type == "no_traffic":
            return (
                f"{alert_config.type} {alert_config.timeframe or 'default'} -> "
                f"{self._format_alert_channels(alert_config.notify or ['telegram'])}"
            )

        if alert_config.type == "traffic_change":
            return (
                f"{alert_config.type} +/-{alert_config.change_percent or 30}%/{alert_config.compare_window or '1h'} -> "
                f"{self._format_alert_channels(alert_config.notify or ['telegram'])}"
            )

        timeframe = alert_config.timeframe or "default"
        return (
            f"{alert_config.type} {timeframe} -> "
            f"{self._format_alert_channels(alert_config.notify or ['telegram'])}"
        )

    def _describe_rule_alert(self, rule) -> str:
        """Build a compact global rule description for startup messages."""
        rule_type = rule.type.value if hasattr(rule.type, "value") else str(rule.type)
        target = rule.service or rule.sa_id or "global"
        details = [rule_type, rule.timeframe]

        if rule.threshold is not None:
            details.append(f"thr={rule.threshold}")

        details.append(f"target={target}")

        return (
            f"{rule.name}: {' '.join(details)} -> "
            f"{self._format_alert_channels(rule.notify)}"
        )

    def _parse_timeframe_to_seconds(self, timeframe: str) -> int:
        """Convert a timeframe like 10m or 2h to seconds."""
        if not timeframe:
            return 300

        unit = timeframe[-1].lower()
        value = int(timeframe[:-1])

        if unit == "h":
            return value * 3600
        if unit == "m":
            return value * 60
        return value * 60

    def _split_provider_groups(self, providers):
        """Split providers into display groups, keeping traffic-appeared providers separate."""
        appearance = []
        critical = []
        normal = []
        low = []

        for provider in providers:
            if provider.has_alert_type("traffic_appeared"):
                appearance.append(provider)
            elif provider.priority.value == "critical":
                critical.append(provider)
            elif provider.priority.value == "normal":
                normal.append(provider)
            else:
                low.append(provider)

        return appearance, critical, normal, low
    
    async def start(self) -> None:
        """Start the service"""
        self._running = True
        
        # Check Datadog connectivity
        dd_status = await self._check_datadog_connectivity()
        
        # Build startup info
        merchants = self.analyzer.get_all_merchants()
        providers = self.analyzer.get_all_providers()
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        is_day = 9 <= now_msk.hour < 21
        
        # Split merchants by priority
        critical_merchants = [m for m in merchants if m.priority == "critical"]
        normal_merchants = [m for m in merchants if m.priority != "critical"]
        
        # Split providers by display category
        appearance_providers, critical_providers, normal_providers, low_providers = self._split_provider_groups(providers)
        enabled_rules = [rule for rule in self.analyzer.get_all_rules() if rule.enabled]
        merchant_alerts_count = sum(
            1 for merchant in merchants for alert_config in merchant.alerts if alert_config.enabled
        )
        provider_alerts_count = sum(
            1 for provider in providers for alert_config in provider.alerts if alert_config.enabled
        )
        
        startup_info = {
            "datadog_status": dd_status,
            "critical_merchants": [
                {
                    "name": m.name,
                    "identifier": m.get_identifier(),
                    "threshold": "5m/10m"
                }
                for m in critical_merchants
            ],
            "normal_merchants": [
                {
                    "name": m.name,
                    "identifier": m.get_identifier(),
                    "threshold": "1h+"
                }
                for m in normal_merchants
            ],
            "critical_providers": [
                {
                    "name": p.name,
                    "service": p.service_name,
                    "threshold": p.get_no_traffic_timeframe(),
                    "change_pct": p.get_traffic_change_percent()
                }
                for p in critical_providers
            ],
            "appearance_providers": [
                {
                    "name": p.name,
                    "service": p.service_name,
                    "threshold": p.get_traffic_appeared_timeframe() or p.get_no_traffic_timeframe()
                }
                for p in appearance_providers
            ],
            "normal_providers": [
                {
                    "name": p.name,
                    "service": p.service_name,
                    "threshold": p.get_no_traffic_timeframe(),
                    "change_pct": p.get_traffic_change_percent()
                }
                for p in normal_providers
            ],
            "low_providers": [
                {
                    "name": p.name,
                    "service": p.service_name,
                    "threshold": p.get_no_traffic_timeframe()
                }
                for p in low_providers
            ],
            "configured_alerts_count": len(enabled_rules) + merchant_alerts_count + provider_alerts_count,
            "msk_time": now_msk.strftime("%H:%M"),
            "period": "day" if is_day else "night",
            "critical_interval": "5m",
            "normal_interval": "30m"
        }
        
        await self._send_startup_notification(startup_info)
        
        # Start scheduler (guarded)
        try:
            if not getattr(self.scheduler, 'running', False):
                self.scheduler.start()
        except Exception as e:
            logger.error("scheduler_start_failed", error=str(e))
        
        # Register hourly report callback for API
        set_hourly_report_callback(self._hourly_report_job)
        
        # Register heartbeat callback for API
        set_heartbeat_callback(self._heartbeat_job)
        
        logger.info(
            "scheduler_started",
            merchants_count=len(merchants),
            check_interval="120s",
            cycle_time=f"{len(merchants) * 120}s",
            rate_limit_friendly=True
        )
        
        # Add heartbeat job if debug mode is enabled
        if self.settings.debug_mode:
            self.scheduler.add_job(
                self._heartbeat_job,
                trigger=IntervalTrigger(seconds=self.settings.heartbeat_interval_seconds),
                id="heartbeat_job",
                name="Heartbeat Job",
                replace_existing=True
            )
            logger.info(
                "heartbeat_enabled",
                interval=self.settings.heartbeat_interval_seconds
            )
        
        # Add hourly report job
        if self.settings.hourly_report_enabled:
            self.scheduler.add_job(
                self._hourly_report_job,
                trigger=CronTrigger(minute=self.settings.hourly_report_minute),
                id="hourly_report_job",
                name="Hourly Traffic Report",
                replace_existing=True
            )
            logger.info(
                "hourly_report_enabled",
                runs_at=f"every hour at :{self.settings.hourly_report_minute:02d}"
            )
        
        # Add conversion monitor job
        if self.settings.conversion_alert_enabled:
            self.scheduler.add_job(
                self._conversion_monitor_job,
                trigger=IntervalTrigger(minutes=self.settings.conversion_alert_interval),
                id="conversion_monitor_job",
                name="Conversion Monitor",
                replace_existing=True
            )
            logger.info(
                "conversion_monitor_enabled",
                interval=f"{self.settings.conversion_alert_interval}m",
                critical_threshold=f"{self.settings.conversion_critical_threshold}%",
                warning_threshold=f"{self.settings.conversion_warning_threshold}%"
            )
        
        # Register Telegram commands and start polling
        if self.alerter.telegram:
            await self._setup_telegram_commands()
        
        # Run initial check
        await self._round_robin_check()
    
    async def _setup_telegram_commands(self) -> None:
        """Setup Telegram bot commands and start polling"""
        tg = self.alerter.telegram
        
        # Register command handlers
        tg.register_command("help", self._cmd_help)
        tg.register_command("start", self._cmd_help)
        tg.register_command("status", self._cmd_status)
        tg.register_command("check", self._cmd_check)
        tg.register_command("heartbeat", self._cmd_heartbeat)
        tg.register_command("report", self._cmd_report)
        tg.register_command("dashboard", self._cmd_dashboard)
        tg.register_command("merchants", self._cmd_merchants)
        tg.register_command("providers", self._cmd_providers)
        tg.register_command("alerts", self._cmd_alerts)
        tg.register_command("analyze", self._cmd_analyze)
        tg.register_command("errors", self._cmd_errors)
        tg.register_command("conversion", self._cmd_conversion)
        tg.register_command("diagnose", self._cmd_diagnose)
        tg.register_command("logerrors", self._cmd_logerrors)
        tg.register_command("monitors", self._cmd_monitors)
        
    async def _round_robin_check(self) -> None:
        """Perform an immediate pass over all merchants to run initial checks.

        This was missing and caused an AttributeError at startup. Keep the
        implementation lightweight: run checks sequentially with a short
        delay to avoid bursting external APIs.
        """
        if not self._running:
            return

        try:
            merchants = self.analyzer.get_all_merchants()
        except Exception:
            merchants = []

        if not merchants:
            logger.debug("round_robin_no_merchants")
            return

        for i, merchant in enumerate(merchants):
            try:
                await self._run_merchant_checks(merchant)
            except Exception as e:
                logger.error("round_robin_merchant_check_error", sa_id=getattr(merchant, 'sa_id', None), error=str(e)[:200])
            # gentle rate limit
            await asyncio.sleep(0.2)
        
        # Start polling in background if telegram notifier is present
        if self.alerter and getattr(self.alerter, "telegram", None):
            try:
                asyncio.create_task(self.alerter.telegram.start_polling())
                logger.info("telegram_polling_started")
            except Exception as e:
                logger.warning("telegram_polling_start_failed", error=str(e)[:200])
        else:
            logger.debug("telegram_not_configured_skip_polling")
    
    async def _cmd_help(self, chat_id: str, args: list) -> None:
        """Handle /help command"""
        base_url = self.settings.api_base_url
        
        message = (
            "📚 **DD Alerting Bot**\n\n"
            "**Commands:**\n"
            "🔹 /status - System status\n"
            "🔹 /check - Quick merchant check (from cache)\n"
            "🔹 /check now - Force check all merchants\n"
            "🔹 /heartbeat - Trigger heartbeat\n"
            "🔹 /report - Trigger hourly report\n"
            "🔹 /providers - Show provider status\n"
            "🔹 /alerts - Show configured alerts\n"
            "🔹 /errors - Error breakdown report\n"
            "🔹 /logerrors - Log errors (status:error)\n"
            "🔹 /monitors - Datadog monitors status\n"
            "🔹 /conversion - Conversion rates\n"
            "🔹 /diagnose - Диагностика всех мерчантов\n"
            "🔹 /analyze - AI анализ логов\n"
            "🔹 /merchants - List all merchants\n"
            "🔹 /help - This help\n\n"
            f"🌐 [Dashboard]({base_url}/dashboard) | [Docs]({base_url}/docs)"
        )
        
        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_status(self, chat_id: str, args: list) -> None:
        """Handle /status command - fast, uses cache"""
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        is_day = 9 <= now_msk.hour < 21
        
        merchants = self.analyzer.get_all_merchants()
        providers = self.analyzer.get_all_providers()
        
        # Split by priority
        critical_m = [m for m in merchants if m.priority == "critical"]
        normal_m = [m for m in merchants if m.priority != "critical"]
        appearance_p, critical_p, normal_p, low_p = self._split_provider_groups(providers)
        
        # Get cached merchant statuses
        ok_count = sum(1 for s in self._merchant_status_cache.values() if s.get("has_traffic"))
        cached_count = len(self._merchant_status_cache)
        
        # Get alerts count
        db = await get_database()
        try:
            recent_alerts = await db.get_recent_alerts(hours=1)
            alerts_count = len(recent_alerts) if recent_alerts else 0
        except:
            alerts_count = 0
        
        message = (
            f"📊 **System Status**\n\n"
            f"⏰ {now_msk.strftime('%Y-%m-%d %H:%M:%S')} MSK\n"
            f"🌓 Period: {'☀️ DAY' if is_day else '🌙 NIGHT'}\n\n"
            f"**Merchants ({len(merchants)}):**\n"
            f"  🔴 Critical: {len(critical_m)} (5m check)\n"
            f"  🟡 Normal: {len(normal_m)} (30m check)\n"
            f"  📈 With traffic: {ok_count}/{cached_count}\n\n"
            f"**Providers ({len(providers)}):**\n"
            f"  🔵 Traffic appeared: {len(appearance_p)}\n"
            f"  🔴 Critical: {len(critical_p)}\n"
            f"  🟡 Normal: {len(normal_p)}\n"
            f"  ⚪ Low: {len(low_p)}\n\n"
            f"🚨 Alerts (1h): {alerts_count}\n"
        )
        
        # Add log errors info
        if self._error_log_cache:
            log_errors = self._error_log_cache.get("total", 0)
            log_window = self._error_log_cache.get("window", "?")
            if log_errors >= self.settings.log_error_critical_threshold:
                message += f"🔥 Log Errors: **{log_errors:,}** ({log_window}) - CRITICAL!\n"
            elif log_errors >= self.settings.log_error_warning_threshold:
                message += f"⚠️ Log Errors: **{log_errors:,}** ({log_window}) - Warning\n"
            elif log_errors >= self.settings.log_error_block_ok_threshold:
                message += f"🟡 Log Errors: {log_errors:,} ({log_window})\n"
            else:
                message += f"📋 Log Errors: {log_errors} ({log_window})\n"
        else:
            message += "📋 Log Errors: _not checked yet_\n"
        
        # Final status with error awareness
        if self._has_high_error_count():
            message += f"⚠️ Service: Running (with log errors!)"
        else:
            message += f"✅ Service: Running"
        
        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_check(self, chat_id: str, args: list) -> None:
        """Handle /check command - show cached status or force check"""
        force_check = "now" in args or "force" in args
        
        if force_check:
            await self.alerter.telegram.send_message("🔄 Force checking all merchants (this may take a minute)...", str(chat_id))
        
        merchants = self.analyzer.get_all_merchants()
        critical_m = [m for m in merchants if m.priority == "critical"]
        normal_m = [m for m in merchants if m.priority != "critical"]
        
        if force_check:
            # Force check all merchants
            for i, merchant in enumerate(merchants):
                if i > 0:
                    await asyncio.sleep(5.0)  # 5 second delay for rate limit
                identifier = merchant.get_identifier()
                try:
                    logs = await self.poller.search_logs(
                        query=merchant.get_query(),
                        from_time="now-5m",
                        to_time="now",
                        limit=100
                    )
                    count = len(logs)
                    count_exceeded = count >= 100
                    self._merchant_status_cache[identifier] = {
                        "name": merchant.name,
                        "status": "🟢" if count >= 10 else ("🟡" if count >= 1 else "⚪"),
                        "count": count,
                        "count_exceeded": count_exceeded,
                        "has_traffic": count > 0,
                        "timestamp": datetime.now(timezone(timedelta(hours=3))).isoformat()
                    }
                except Exception as e:
                    self._merchant_status_cache[identifier] = {
                        "name": merchant.name,
                        "status": "❌",
                        "count": 0,
                        "error": str(e)[:30],
                        "timestamp": datetime.now(timezone(timedelta(hours=3))).isoformat()
                    }
        
        # Build response from cache
        critical_lines = []
        for m in critical_m:
            cached = self._merchant_status_cache.get(m.get_identifier())
            if cached:
                if cached.get("error"):
                    critical_lines.append(f"  {cached['status']} {m.name}: {cached['error']}")
                else:
                    count_str = f"{cached['count']}+" if cached.get('count_exceeded') else str(cached['count'])
                    critical_lines.append(f"  {cached['status']} {m.name}: {count_str}")
            else:
                critical_lines.append(f"  ❓ {m.name}: not checked yet")
        
        normal_lines = []
        for m in normal_m:
            cached = self._merchant_status_cache.get(m.get_identifier())
            if cached:
                if cached.get("error"):
                    normal_lines.append(f"  {cached['status']} {m.name}: {cached['error']}")
                else:
                    count_str = f"{cached['count']}+" if cached.get('count_exceeded') else str(cached['count'])
                    normal_lines.append(f"  {cached['status']} {m.name}: {count_str}")
            else:
                normal_lines.append(f"  ❓ {m.name}: not checked yet")
        
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        
        message = (
            f"🔍 **Merchant Status**\n"
            f"⏰ {now_msk.strftime('%H:%M:%S')} MSK\n\n"
            f"🔴 **Critical (5m check):**\n"
            f"{chr(10).join(critical_lines)}\n\n"
            f"🟡 **Normal (30m check):**\n"
            f"{chr(10).join(normal_lines)}\n\n"
            f"_Use /check now to force refresh_"
        )
        
        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_heartbeat(self, chat_id: str, args: list) -> None:
        """Handle /heartbeat command"""
        await self.alerter.telegram.send_message("💓 Triggering heartbeat...", str(chat_id))
        await self._heartbeat_job()
    
    async def _cmd_report(self, chat_id: str, args: list) -> None:
        """Handle /report command"""
        await self.alerter.telegram.send_message("📊 Generating hourly report (this takes ~30 sec)...", str(chat_id))
        await self._hourly_report_job()
    
    async def _cmd_providers(self, chat_id: str, args: list) -> None:
        """Handle /providers command - show provider status"""
        providers = self.analyzer.get_all_providers()
        
        if not providers:
            await self.alerter.telegram.send_message("❌ No providers configured", str(chat_id))
            return
        
        appearance_p, critical_p, normal_p, low_p = self._split_provider_groups(providers)
        
        # Build response from cache
        critical_lines = []
        for p in critical_p:
            cached = self._provider_status_cache.get(p.service_name)
            if cached:
                count_str = f"{cached.get('count', 0)}+" if cached.get('count_exceeded') else str(cached.get('count', 0))
                critical_lines.append(f"  {cached.get('status', '❓')} {p.name}: {count_str}")
            else:
                critical_lines.append(f"  ❓ {p.name}: not checked yet")
        
        appearance_lines = []
        for p in appearance_p:
            cached = self._provider_status_cache.get(p.service_name)
            if cached:
                count_str = f"{cached.get('count', 0)}+" if cached.get('count_exceeded') else str(cached.get('count', 0))
                appearance_lines.append(f"  {cached.get('status', '❓')} {p.name}: {count_str}")
            else:
                appearance_lines.append(f"  ❓ {p.name}: not checked yet")

        normal_lines = []
        for p in normal_p:
            cached = self._provider_status_cache.get(p.service_name)
            if cached:
                count_str = f"{cached.get('count', 0)}+" if cached.get('count_exceeded') else str(cached.get('count', 0))
                normal_lines.append(f"  {cached.get('status', '❓')} {p.name}: {count_str}")
            else:
                normal_lines.append(f"  ❓ {p.name}: not checked yet")

        low_lines = []
        for p in low_p:
            cached = self._provider_status_cache.get(p.service_name)
            if cached:
                count_str = f"{cached.get('count', 0)}+" if cached.get('count_exceeded') else str(cached.get('count', 0))
                low_lines.append(f"  {cached.get('status', '❓')} {p.name}: {count_str}")
            else:
                low_lines.append(f"  ❓ {p.name}: not checked yet")
        
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        
        message = (
            f"🔌 **Provider Status**\n"
            f"⏰ {now_msk.strftime('%H:%M:%S')} MSK\n\n"
            f"🔵 **Traffic Appeared** (alert when traffic starts):\n"
            f"{chr(10).join(appearance_lines) if appearance_lines else '  _None_'}\n\n"
            f"🔴 **Critical** (alert 5m + ±30%):\n"
            f"{chr(10).join(critical_lines) if critical_lines else '  _None_'}\n\n"
            f"🟡 **Normal** (alert 15m-30m):\n"
            f"{chr(10).join(normal_lines) if normal_lines else '  _None_'}\n\n"
            f"⚪ **Low** (alert 2h):\n"
            f"{chr(10).join(low_lines) if low_lines else '  _None_'}\n\n"
            f"_Providers are checked with hourly report_"
        )
        
        await self.alerter.telegram.send_message(message, str(chat_id))

    async def _cmd_alerts(self, chat_id: str, args: list) -> None:
        """Handle /alerts command - show configured alert rules."""
        rules = [rule for rule in self.analyzer.get_all_rules() if rule.enabled]
        merchants = self.analyzer.get_all_merchants()
        providers = self.analyzer.get_all_providers()

        global_rule_lines = [
            f"• {self._describe_rule_alert(rule)}"
            for rule in rules
        ] or ["  _None_"]

        merchant_lines = []
        for merchant in merchants:
            enabled_alerts = [
                self._describe_merchant_alert(alert_config, merchant.notify_default)
                for alert_config in merchant.alerts
                if alert_config.enabled
            ]
            if enabled_alerts:
                merchant_lines.append(f"• {merchant.name}: {'; '.join(enabled_alerts)}")

        if not merchant_lines:
            merchant_lines.append("  _None_")

        provider_lines = []
        for provider in providers:
            enabled_alerts = [
                self._describe_provider_alert(alert_config)
                for alert_config in provider.alerts
                if alert_config.enabled
            ]
            if enabled_alerts:
                provider_lines.append(f"• {provider.name}: {'; '.join(enabled_alerts)}")

        if not provider_lines:
            provider_lines.append("  _None_")

        total_alerts = len(rules) + sum(
            1 for merchant in merchants for alert_config in merchant.alerts if alert_config.enabled
        ) + sum(
            1 for provider in providers for alert_config in provider.alerts if alert_config.enabled
        )

        lines = [
            f"🚨 **Configured Alerts ({total_alerts})**",
            "",
            f"🌐 **Global rules ({len(rules)}):**",
            *global_rule_lines,
            "",
            "🏪 **Merchant alerts:**",
            *merchant_lines,
            "",
            "🔌 **Provider alerts:**",
            *provider_lines,
        ]

        message = "\n".join(lines)

        if len(message) > 4000:
            chunks = []
            current = []
            current_len = 0
            for line in lines:
                line_len = len(line) + 1
                if current and current_len + line_len > 3900:
                    chunks.append("\n".join(current))
                    current = [line]
                    current_len = line_len
                else:
                    current.append(line)
                    current_len += line_len
            if current:
                chunks.append("\n".join(current))

            for index, chunk in enumerate(chunks):
                if index > 0:
                    await asyncio.sleep(1)
                await self.alerter.telegram.send_message(chunk, str(chat_id))
            return

        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_analyze(self, chat_id: str, args: list) -> None:
        """
        Handle /analyze command - AI-powered log analysis.
        
        Usage:
            /analyze - Quick summary of last hour
            /analyze anomaly - Check for anomalies
            /analyze SA123... - Analyze specific merchant
            /analyze troubleshoot <description> - Troubleshoot issue
        """
        await self.alerter.telegram.send_message(
            "🤖 Анализирую логи...",
            str(chat_id)
        )
        
        try:
            # Lazy import to avoid circular imports
            from .analytics import AIClient, LogStore, LogAnalyzer
            
            # Initialize AI components if needed
            if not hasattr(self, '_ai_analyzer') or self._ai_analyzer is None:
                self._ai_client = AIClient(
                    lm_studio_url=self.settings.lm_studio_url,
                    openrouter_key=self.settings.openrouter_api_key,
                    openrouter_model=self.settings.openrouter_model,
                    prefer_local=self.settings.ai_prefer_local
                )
                self._log_store = LogStore(
                    retention_hours=self.settings.log_retention_hours
                )
                await self._log_store.init()
                self._ai_analyzer = LogAnalyzer(self._ai_client, self._log_store)
            
            # Parse arguments
            analysis_type = "summary"
            sa_id = None
            description = None
            hours = 1
            
            if args:
                first_arg = args[0].lower()
                
                if first_arg in ("anomaly", "anomalies"):
                    analysis_type = "anomaly"
                    hours = 6
                elif first_arg in ("pattern", "patterns"):
                    analysis_type = "pattern"
                    hours = 24
                elif first_arg == "troubleshoot" and len(args) > 1:
                    analysis_type = "troubleshoot"
                    description = " ".join(args[1:])
                elif first_arg.startswith("sa"):
                    sa_id = args[0]  # Keep original case
                    hours = 2
            
            # First, store recent logs from Datadog
            query = f"*{sa_id}*" if sa_id else "service:partner-*"
            logs = await self.poller.search_logs(
                query=query,
                from_time=f"now-{hours}h",
                to_time="now",
                limit=200
            )
            
            if logs:
                await self._log_store.store_logs(logs)
            
            # Run analysis
            if analysis_type == "troubleshoot" and description:
                result = await self._ai_analyzer.troubleshoot(
                    description=description,
                    sa_id=sa_id,
                    hours=hours
                )
            else:
                analysis = await self._ai_analyzer.analyze_logs(
                    analysis_type=analysis_type,
                    sa_id=sa_id,
                    hours=hours,
                    use_cache=False
                )
                result = analysis.get("result", "Ошибка анализа")
            
            # Clean AI result from potentially broken markdown
            # Replace problematic characters that break Telegram markdown parsing
            def clean_markdown(text: str) -> str:
                """Remove or escape broken markdown from AI response"""
                import re
                # Remove code blocks with potential issues
                text = re.sub(r'```[\s\S]*?```', lambda m: m.group(0).replace('`', ''), text)
                # Count backticks - if odd number, remove the last one
                backtick_count = text.count('`')
                if backtick_count % 2 != 0:
                    # Find last backtick and remove it
                    last_idx = text.rfind('`')
                    text = text[:last_idx] + text[last_idx+1:]
                # Same for asterisks (bold)
                star_pairs = len(re.findall(r'\*\*', text))
                if star_pairs % 2 != 0:
                    # Remove last **
                    last_idx = text.rfind('**')
                    if last_idx >= 0:
                        text = text[:last_idx] + text[last_idx+2:]
                # Same for underscores (italic)  
                underscore_count = text.count('_')
                if underscore_count % 2 != 0:
                    last_idx = text.rfind('_')
                    text = text[:last_idx] + text[last_idx+1:]
                return text
            
            result = clean_markdown(result)
            
            # Check AI status
            ai_status = await self._ai_analyzer.get_status()
            provider_info = ""
            if ai_status.get("lm_studio_available"):
                provider_info = "🏠 LM Studio"
            elif ai_status.get("ai", {}).get("openrouter", {}).get("configured"):
                provider_info = "☁️ OpenRouter"
            else:
                provider_info = "⚠️ AI недоступен"
            
            # Format response
            emoji = {
                "summary": "📊",
                "anomaly": "🔍",
                "pattern": "📈",
                "troubleshoot": "🔧"
            }.get(analysis_type, "🤖")
            
            message = (
                f"{emoji} **AI Анализ** ({analysis_type})\n"
                f"_{provider_info} | {len(logs)} логов | {hours}ч._\n\n"
                f"{result}"
            )
            
            # Telegram has 4096 char limit
            if len(message) > 4000:
                message = message[:3997] + "..."
            
            await self.alerter.telegram.send_message(message, str(chat_id))
            
        except Exception as e:
            logger.error("analyze_command_error", error=str(e))
            await self.alerter.telegram.send_message(
                f"❌ Ошибка анализа: {str(e)[:100]}",
                str(chat_id)
            )
    
    async def _cmd_errors(self, chat_id: str, args: list) -> None:
        """
        Handle /errors command - show error breakdown.
        
        Usage:
            /errors - Errors for last hour
            /errors 2h - Errors for last 2 hours
        """
        await self.alerter.telegram.send_message("🔄 Собираю ошибки...", str(chat_id))
        
        try:
            # Parse timeframe
            timeframe = "1h"
            if args and args[0].endswith("h"):
                timeframe = args[0]
            
            # Error categories
            error_types = {
                "DECLINED": {"count": 0, "merchants": {}, "providers": {}, "emoji": "🚫", "desc": "Bank declined"},
                "FAILED": {"count": 0, "merchants": {}, "providers": {}, "emoji": "❌", "desc": "Technical error"},
                "EXPIRED": {"count": 0, "merchants": {}, "providers": {}, "emoji": "⏰", "desc": "Payment timeout"},
                "REJECTED": {"count": 0, "merchants": {}, "providers": {}, "emoji": "🛑", "desc": "Provider rejected"},
                "CANCELED": {"count": 0, "merchants": {}, "providers": {}, "emoji": "↩️", "desc": "User canceled"}
            }
            
            merchants = self.analyzer.get_all_merchants()
            merchant_sa_map = {m.sa_id: m.name for m in merchants if m.sa_id}
            
            total_errors = 0
            error_reasons = {}  # {reason: count}
            
            # Query each error type
            for err_type in error_types:
                await asyncio.sleep(2.0)  # Rate limit
                try:
                    logs = await self.poller.search_logs(
                        query=f"{err_type}",
                        from_time=f"now-{timeframe}",
                        to_time="now",
                        limit=500
                    )
                    
                    error_types[err_type]["count"] = len(logs)
                    total_errors += len(logs)
                    
                    for log in logs:
                        msg = log.get("attributes", {}).get("message", "")
                        svc = log.get("attributes", {}).get("service", "")
                        
                        # Extract provider
                        if "partner-" in svc:
                            provider = svc.replace("partner-", "").replace("-adapter", "")
                            error_types[err_type]["providers"][provider] = error_types[err_type]["providers"].get(provider, 0) + 1
                        
                        # Extract merchant by SA_ID in message
                        for sa_id, name in merchant_sa_map.items():
                            if sa_id in msg:
                                error_types[err_type]["merchants"][name] = error_types[err_type]["merchants"].get(name, 0) + 1
                                break
                        
                        # Extract error reason
                        if "reason" in msg.lower():
                            import re
                            reason_match = re.search(r'reason[=:"\s]+([^,"\]\)]+)', msg, re.IGNORECASE)
                            if reason_match:
                                reason = reason_match.group(1).strip()[:50]
                                error_reasons[reason] = error_reasons.get(reason, 0) + 1
                                
                except Exception as e:
                    logger.warning(f"error_query_failed", err_type=err_type, error=str(e))
            
            # Build message
            lines = [f"❌ **Error Report** ({timeframe})\n"]
            
            # Summary by type
            lines.append("**By Type:**")
            for err_type, data in error_types.items():
                if data["count"] > 0:
                    lines.append(f"{data['emoji']} {err_type}: {data['count']} ({data['desc']})")
            
            if total_errors == 0:
                lines.append("✅ No errors found!")
            else:
                lines.append(f"\n📊 Total: {total_errors} errors")
                
                # Top merchants by errors
                merchant_totals = {}
                for err_type, data in error_types.items():
                    for m, cnt in data["merchants"].items():
                        merchant_totals[m] = merchant_totals.get(m, 0) + cnt
                
                if merchant_totals:
                    lines.append("\n**Top Merchants by Errors:**")
                    sorted_merchants = sorted(merchant_totals.items(), key=lambda x: -x[1])[:5]
                    for name, cnt in sorted_merchants:
                        lines.append(f"• {name}: {cnt}")
                
                # Provider breakdown
                provider_totals = {}
                for err_type, data in error_types.items():
                    for p, cnt in data["providers"].items():
                        if p not in provider_totals:
                            provider_totals[p] = {"total": 0}
                        provider_totals[p]["total"] += cnt
                        provider_totals[p][err_type] = cnt
                
                if provider_totals:
                    lines.append("\n**By Provider:**")
                    for provider, stats in sorted(provider_totals.items(), key=lambda x: -x[1]["total"])[:5]:
                        breakdown = ", ".join([f"{k}: {v}" for k, v in stats.items() if k != "total"])
                        lines.append(f"• {provider}: {stats['total']} ({breakdown})")
                
                # Top error reasons
                if error_reasons:
                    lines.append("\n**Top Reasons:**")
                    sorted_reasons = sorted(error_reasons.items(), key=lambda x: -x[1])[:5]
                    for reason, cnt in sorted_reasons:
                        lines.append(f"• {reason}: {cnt}")
            
            message = "\n".join(lines)
            if len(message) > 4000:
                message = message[:3997] + "..."
            
            await self.alerter.telegram.send_message(message, str(chat_id))
            
        except Exception as e:
            logger.error("errors_command_error", error=str(e))
            await self.alerter.telegram.send_message(f"❌ Error: {str(e)[:100]}", str(chat_id))
    
    async def _cmd_conversion(self, chat_id: str, args: list) -> None:
        """
        Handle /conversion command - show conversion rates by provider.
        
        Usage:
            /conversion - Conversion for last hour
            /conversion 2h - Conversion for last 2 hours
        """
        await self.alerter.telegram.send_message("🔄 Считаю конверсию...", str(chat_id))
        
        try:
            # Parse timeframe
            timeframe = "1h"
            if args and args[0].endswith("h"):
                timeframe = args[0]
            
            provider_stats = {}  # {provider: {success: N, failed: N, total: N}}
            global_success = 0
            global_failed = 0
            
            # Get all logs from each provider and analyze statuses
            providers = self.analyzer.get_all_providers()
            for i, provider in enumerate(providers):
                if i > 0:
                    await asyncio.sleep(2.0)
                
                try:
                    query = f"service:{provider.service_name}" if provider.service_name else f"*{provider.name}*"
                    logs = await self.poller.search_logs(
                        query=query,
                        from_time=f"now-{timeframe}",
                        to_time="now",
                        limit=1000
                    )
                    
                    prov_name = provider.name.lower()
                    if prov_name not in provider_stats:
                        provider_stats[prov_name] = {"success": 0, "failed": 0, "total": 0}
                    
                    for log in logs:
                        msg = log.get("attributes", {}).get("message", "").upper()
                        provider_stats[prov_name]["total"] += 1
                        
                        # Check for success statuses
                        if any(s in msg for s in ["CAPTURED", "DEPOSITED", "COMPLETED", "SUCCESS"]):
                            provider_stats[prov_name]["success"] += 1
                            global_success += 1
                        # Check for error statuses  
                        elif any(e in msg for e in ["DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"]):
                            provider_stats[prov_name]["failed"] += 1
                            global_failed += 1
                            
                except Exception as e:
                    logger.warning("conversion_provider_error", provider=provider.name, error=str(e))
            
            # Calculate global conversion
            global_total = global_success + global_failed
            global_conv = (global_success / global_total * 100) if global_total > 0 else 0
            global_emoji = "🟢" if global_conv >= 90 else ("🟡" if global_conv >= 70 else "🔴")
            
            # Build message
            lines = [f"📊 **Conversion Report** ({timeframe})\n"]
            
            # Global stats
            lines.append(f"{global_emoji} **Global: {global_conv:.1f}%** ({global_success}/{global_total})")
            lines.append(f"✅ Success: {global_success} | ❌ Failed: {global_failed}\n")
            
            if provider_stats:
                lines.append("**By Provider:**")
                # Sort by total volume
                sorted_providers = sorted(
                    provider_stats.items(), 
                    key=lambda x: x[1]["total"], 
                    reverse=True
                )
                
                for provider, stats in sorted_providers:
                    total_completed = stats["success"] + stats["failed"]
                    if total_completed > 0:
                        conv = (stats["success"] / total_completed * 100)
                        emoji = "🟢" if conv >= 90 else ("🟡" if conv >= 70 else "🔴")
                        lines.append(
                            f"{emoji} {provider}: {conv:.1f}% "
                            f"({stats['success']}/{total_completed})"
                        )
            else:
                lines.append("⚪ No completed transactions found")
            
            # Get merchant traffic counts (for context)
            merchants = self.analyzer.get_all_merchants()
            merchant_traffic = []
            
            for i, merchant in enumerate(merchants[:5]):  # Top 5 only to save API calls
                if i > 0:
                    await asyncio.sleep(2.0)
                try:
                    query = merchant.get_query() if hasattr(merchant, 'get_query') else f"*{merchant.sa_id}*"
                    logs = await self.poller.search_logs(
                        query=query,
                        from_time=f"now-{timeframe}",
                        to_time="now",
                        limit=100
                    )
                    if len(logs) > 0:
                        merchant_traffic.append({"name": merchant.name, "count": len(logs)})
                except:
                    pass
            
            if merchant_traffic:
                lines.append("\n**Merchant Traffic (top 5):**")
                for m in sorted(merchant_traffic, key=lambda x: -x["count"]):
                    lines.append(f"📦 {m['name']}: {m['count']} requests")
            
            # Alerts threshold info
            lines.append("\n_Thresholds: 🟢 ≥90% | 🟡 70-89% | 🔴 <70%_")
            
            message = "\n".join(lines)
            if len(message) > 4000:
                message = message[:3997] + "..."
            
            await self.alerter.telegram.send_message(message, str(chat_id))
            
        except Exception as e:
            logger.error("conversion_command_error", error=str(e))
            await self.alerter.telegram.send_message(f"❌ Error: {str(e)[:100]}", str(chat_id))
    
    async def _cmd_logerrors(self, chat_id: str, args: list) -> None:
        """
        Handle /logerrors command - show log errors (status:error from Datadog).
        
        Usage:
            /logerrors - Errors for last 15m (default)
            /logerrors 1h - Errors for last hour
        """
        await self.alerter.telegram.send_message("🔄 Собираю ошибки из логов (status:error)...", str(chat_id))
        
        try:
            # Parse timeframe
            timeframe = self.settings.log_error_check_window  # default 15m
            if args and (args[0].endswith("m") or args[0].endswith("h")):
                timeframe = args[0]
            
            # Get error counts
            error_data = await self.poller.count_error_logs(
                from_time=f"now-{timeframe}",
                to_time="now",
                limit=1000
            )
            
            total_errors = error_data.get("total_errors", 0)
            by_service = error_data.get("by_service", {})
            sample_errors = error_data.get("sample_errors", [])
            
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            
            # Update cache
            self._error_log_cache = {
                "total": total_errors,
                "by_service": by_service,
                "samples": sample_errors,
                "timestamp": now_msk.isoformat(),
                "window": timeframe
            }
            
            # Determine status
            if total_errors >= self.settings.log_error_critical_threshold:
                status_emoji = "🔥"
                status_text = "CRITICAL"
            elif total_errors >= self.settings.log_error_warning_threshold:
                status_emoji = "⚠️"
                status_text = "WARNING"
            elif total_errors >= self.settings.log_error_block_ok_threshold:
                status_emoji = "🟡"
                status_text = "ELEVATED"
            elif total_errors > 0:
                status_emoji = "⚪"
                status_text = "NORMAL"
            else:
                status_emoji = "✅"
                status_text = "OK"
            
            # Build message
            message = (
                f"📋 **Log Errors (status:error)**\n\n"
                f"⏰ {now_msk.strftime('%H:%M:%S')} MSK\n"
                f"📊 Window: {timeframe}\n\n"
                f"**Total: {status_emoji} {total_errors:,} errors ({status_text})**\n"
                f"• Critical threshold: {self.settings.log_error_critical_threshold}\n"
                f"• Warning threshold: {self.settings.log_error_warning_threshold}\n"
                f"• Block OK threshold: {self.settings.log_error_block_ok_threshold}\n\n"
            )
            
            # By service breakdown
            if by_service:
                message += "**By Service:**\n"
                sorted_services = sorted(by_service.items(), key=lambda x: x[1]["count"], reverse=True)[:10]
                for svc, data in sorted_services:
                    count = data["count"]
                    pct = (count / total_errors * 100) if total_errors > 0 else 0
                    bar = "█" * int(pct / 10) + "░" * (10 - int(pct / 10))
                    message += f"• `{svc}`: {count:,} ({pct:.0f}%) {bar}\n"
                message += "\n"
            
            # Sample errors
            if sample_errors:
                message += "**Sample Errors:**\n"
                for sample in sample_errors[:5]:
                    svc = sample.get("service", "?")
                    msg = sample.get("message", "")[:100]
                    message += f"• [{svc}] `{msg}...`\n"
                message += "\n"
            
            # Status assessment
            if total_errors == 0:
                message += "✅ **No errors detected!**"
            elif total_errors < self.settings.log_error_block_ok_threshold:
                message += "📊 **Status: Within normal range**"
            elif total_errors < self.settings.log_error_warning_threshold:
                message += "⚠️ **Status: Elevated - review recommended**"
            elif total_errors < self.settings.log_error_critical_threshold:
                message += "🟠 **Status: High - investigation needed**"
            else:
                message += "🔥 **Status: CRITICAL - immediate action required!**"
            
            if len(message) > 4000:
                message = message[:3997] + "..."
            
            await self.alerter.telegram.send_message(message, str(chat_id))
            
        except Exception as e:
            logger.error("logerrors_command_error", error=str(e))
            await self.alerter.telegram.send_message(f"❌ Error: {str(e)[:100]}", str(chat_id))
    
    async def _cmd_monitors(self, chat_id: str, args: list) -> None:
        """
        Handle /monitors command - show Datadog monitors status.
        
        Usage:
            /monitors - Show all alerting/warning monitors
            /monitors all - Show all monitors including OK
        """
        await self.alerter.telegram.send_message("🔄 Проверяю инфраструктурные мониторы Datadog...", str(chat_id))
        
        try:
            show_all = args and args[0].lower() == "all"
            
            # Get monitor status
            status = await self.poller.get_monitor_status()
            
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            
            summary = status.get("summary", {})
            by_state = status.get("by_state", {})
            
            # Determine overall status
            alert_count = summary.get("Alert", 0)
            warn_count = summary.get("Warn", 0)
            
            if alert_count > 0:
                status_emoji = "🔥"
                status_text = "ALERTING"
            elif warn_count > 0:
                status_emoji = "⚠️"
                status_text = "WARNING"
            else:
                status_emoji = "✅"
                status_text = "OK"
            
            # Build message
            message = (
                f"🖥️ **Datadog Monitors**\n\n"
                f"⏰ {now_msk.strftime('%H:%M:%S')} MSK\n\n"
                f"**Status: {status_emoji} {status_text}**\n\n"
                f"**Summary:**\n"
            )
            
            for state, count in sorted(summary.items()):
                state_emoji = {"Alert": "🔴", "Warn": "🟠", "OK": "🟢", "No Data": "⚪"}.get(state, "❓")
                message += f"• {state_emoji} {state}: {count}\n"
            
            message += "\n"
            
            # Show alerting monitors
            if by_state.get("Alert"):
                message += "**🔴 Alerting:**\n"
                for mon in by_state["Alert"][:10]:
                    name = mon.get("name", "?")[:50]
                    message += f"• `{name}`\n"
                message += "\n"
            
            # Show warning monitors
            if by_state.get("Warn"):
                message += "**🟠 Warning:**\n"
                for mon in by_state["Warn"][:10]:
                    name = mon.get("name", "?")[:50]
                    message += f"• `{name}`\n"
                message += "\n"
            
            # Show No Data monitors
            if by_state.get("No Data"):
                message += "**⚪ No Data:**\n"
                for mon in by_state["No Data"][:5]:
                    name = mon.get("name", "?")[:50]
                    message += f"• `{name}`\n"
                message += "\n"
            
            # Show OK monitors only if requested
            if show_all and by_state.get("OK"):
                message += "**🟢 OK:**\n"
                for mon in by_state["OK"][:15]:
                    name = mon.get("name", "?")[:50]
                    message += f"• `{name}`\n"
                message += "\n"
            elif by_state.get("OK"):
                message += f"_+ {len(by_state['OK'])} OK monitors (use /monitors all to see)_\n"
            
            # Status assessment
            if alert_count > 0:
                message += "\n🔥 **Требуется внимание! Есть алерты в инфраструктуре.**"
            elif warn_count > 0:
                message += "\n⚠️ **Есть предупреждения, рекомендуется проверить.**"
            else:
                message += "\n✅ **Все мониторы в норме.**"
            
            if len(message) > 4000:
                message = message[:3997] + "..."
            
            await self.alerter.telegram.send_message(message, str(chat_id))
            
        except Exception as e:
            logger.error("monitors_command_error", error=str(e))
            await self.alerter.telegram.send_message(f"❌ Error: {str(e)[:100]}", str(chat_id))
    
    async def _cmd_diagnose(self, chat_id: str, args: list) -> None:
        """Handle /diagnose command - test query for each merchant"""
        await self.alerter.telegram.send_message("🔍 Диагностика мерчантов...", str(chat_id))
        
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        is_day = 9 <= now_msk.hour < 21
        
        merchants = self.analyzer.get_all_merchants()
        results = []
        
        for i, merchant in enumerate(merchants):
            if i > 0:
                await asyncio.sleep(2.0)  # Rate limit
            
            try:
                # Get timeframe from config
                alert_config = merchant.get_alert_config("no_traffic")
                if alert_config:
                    timeframe = alert_config.get_current_timeframe()
                else:
                    timeframe = "5m" if is_day else "10m"
                
                # Get query
                query = merchant.get_query()
                
                # Execute search
                logs = await self.poller.search_logs(
                    query=query,
                    from_time=f"now-{timeframe}",
                    to_time="now",
                    limit=10
                )
                
                count = len(logs)
                emoji = "✅" if count > 0 else "⚠️"
                
                results.append({
                    "name": merchant.name,
                    "priority": merchant.priority.value if hasattr(merchant.priority, 'value') else str(merchant.priority),
                    "query": query,
                    "timeframe": timeframe,
                    "count": count,
                    "emoji": emoji
                })
                
            except Exception as e:
                results.append({
                    "name": merchant.name,
                    "priority": str(merchant.priority),
                    "query": merchant.get_query() if hasattr(merchant, 'get_query') else "?",
                    "timeframe": "?",
                    "count": -1,
                    "emoji": "❌",
                    "error": str(e)[:50]
                })
        
        # Build report
        lines = [
            f"🔎 **Диагностика мерчантов**",
            f"⏰ {now_msk.strftime('%H:%M')} MSK ({'Day' if is_day else 'Night'})\n"
        ]
        
        # Group by status
        ok = [r for r in results if r["count"] > 0]
        no_traffic = [r for r in results if r["count"] == 0]
        errors = [r for r in results if r["count"] < 0]
        
        lines.append(f"**Статус:** ✅ {len(ok)} | ⚠️ {len(no_traffic)} | ❌ {len(errors)}\n")
        
        # Show details
        for r in results:
            if r["count"] >= 0:
                lines.append(
                    f"{r['emoji']} **{r['name']}** ({r['priority']})\n"
                    f"   Query: `{r['query'][:40]}{'...' if len(r['query']) > 40 else ''}`\n"
                    f"   Period: {r['timeframe']} → Logs: **{r['count']}**"
                )
            else:
                lines.append(
                    f"{r['emoji']} **{r['name']}** - ERROR\n"
                    f"   {r.get('error', 'Unknown error')}"
                )
        
        message = "\n".join(lines)
        
        # Split if too long
        if len(message) > 4000:
            # Send in parts
            part1 = "\n".join(lines[:len(lines)//2])
            part2 = "\n".join(lines[len(lines)//2:])
            await self.alerter.telegram.send_message(part1, str(chat_id))
            await asyncio.sleep(1)
            await self.alerter.telegram.send_message(part2, str(chat_id))
        else:
            await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_dashboard(self, chat_id: str, args: list) -> None:
        """Handle /dashboard command - quick summary from cache"""
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        is_day = 9 <= now_msk.hour < 21
        
        merchants = self.analyzer.get_all_merchants()
        providers = self.analyzer.get_all_providers()
        
        # Count from cache
        ok_count = sum(1 for s in self._merchant_status_cache.values() if s.get("has_traffic"))
        err_count = sum(1 for s in self._merchant_status_cache.values() if s.get("error"))
        
        # Get alerts
        db = await get_database()
        try:
            recent_alerts = await db.get_recent_alerts(hours=1)
            alerts_count = len(recent_alerts) if recent_alerts else 0
        except:
            alerts_count = 0
        
        # Status based on merchant traffic
        if not self._merchant_status_cache:
            status_emoji = "❓"
            status_text = "No data yet"
        elif err_count > len(merchants) // 2:
            status_emoji = "🔴"
            status_text = "API issues"
        elif ok_count >= len(merchants) * 0.8:
            status_emoji = "🟢"
            status_text = "All systems OK"
        elif ok_count >= len(merchants) * 0.5:
            status_emoji = "🟡"
            status_text = "Some issues"
        else:
            status_emoji = "🔴"
            status_text = "Traffic issues"
        
        message = (
            f"📈 **Dashboard** ({now_msk.strftime('%H:%M')} MSK)\n\n"
            f"{status_emoji} **Status: {status_text}**\n"
            f"🌓 Period: {'☀️ DAY' if is_day else '🌙 NIGHT'}\n\n"
            f"👥 Merchants with traffic: {ok_count}/{len(merchants)}\n"
            f"🔌 Providers configured: {len(providers)}\n"
            f"🚨 Alerts (1h): {alerts_count}\n\n"
            f"_Use /check for details, /report for full report_"
            f"{self.help_footer}"
        )
        
        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _cmd_merchants(self, chat_id: str, args: list) -> None:
        """Handle /merchants command - list all merchants with status"""
        merchants = self.analyzer.get_all_merchants()
        critical_m = [m for m in merchants if m.priority == "critical"]
        normal_m = [m for m in merchants if m.priority != "critical"]
        
        critical_lines = []
        for m in critical_m:
            cached = self._merchant_status_cache.get(m.get_identifier())
            status = cached.get("status", "❓") if cached else "❓"
            critical_lines.append(f"  {status} **{m.name}**\n     `{m.get_identifier()}`")
        
        normal_lines = []
        for m in normal_m:
            cached = self._merchant_status_cache.get(m.get_identifier())
            status = cached.get("status", "❓") if cached else "❓"
            normal_lines.append(f"  {status} **{m.name}**\n     `{m.get_identifier()}`")
        
        message = (
            f"👥 **Merchants ({len(merchants)})**\n\n"
            f"🔴 **Critical** (5m check):\n"
            f"{chr(10).join(critical_lines)}\n\n"
            f"🟡 **Normal** (30m check):\n"
            f"{chr(10).join(normal_lines)}"
        )
        
        await self.alerter.telegram.send_message(message, str(chat_id))
    
    async def _send_startup_notification(self, info: dict) -> None:
        """Send startup notification with merchant and provider details by priority groups"""
        msk_tz = timezone(timedelta(hours=3))
        now_msk = datetime.now(msk_tz)
        
        # Critical merchants list
        critical_list = "\n".join([
            f"  • {m['name']}: `{m['identifier']}`"
            for m in info.get("critical_merchants", [])
        ]) or "  _None_"
        
        # Normal merchants list
        normal_list = "\n".join([
            f"  • {m['name']}: `{m['identifier']}`"
            for m in info.get("normal_merchants", [])
        ]) or "  _None_"
        
        # Critical providers list
        critical_providers_list = "\n".join([
            f"  • {p['name']}: alert {p['threshold']}, ±{p.get('change_pct', 30)}%"
            for p in info.get("critical_providers", [])
        ]) or "  _None_"

        # Providers where alert should fire when traffic appears
        appearance_providers_list = "\n".join([
            f"  • {p['name']}: alert if traffic appeared in {p['threshold']}"
            for p in info.get("appearance_providers", [])
        ]) or "  _None_"

        # Normal priority providers list
        normal_providers_list = "\n".join([
            f"  • {p['name']}: alert {p['threshold']}"
            + (f", ±{p['change_pct']}%" if p.get("change_pct") is not None else "")
            for p in info.get("normal_providers", [])
        ]) or "  _None_"
        
        # Low priority providers list
        low_providers_list = "\n".join([
            f"  • {p['name']}: alert {p['threshold']}"
            for p in info.get("low_providers", [])
        ]) or "  _None_"

        total_merchants = len(info.get('critical_merchants', [])) + len(info.get('normal_merchants', []))
        total_providers = (
            len(info.get('appearance_providers', []))
            + len(info.get('critical_providers', []))
            + len(info.get('normal_providers', []))
            + len(info.get('low_providers', []))
        )
        total_alerts = info.get('configured_alerts_count', 0)
        
        message = (
            f"🚀 **DD Alerting Service Started**\n\n"
            f"⏰ Time: {now_msk.strftime('%Y-%m-%d %H:%M:%S')} MSK\n"
            f"📡 Datadog API: {info['datadog_status']}\n"
            f"🌓 Period: {info['period'].upper()} (09:00-21:00 = day)\n\n"
            f"**📦 MERCHANTS ({total_merchants})**\n"
            f"🔴 **Critical** check 5m, alert 5m/10m:\n"
            f"{critical_list}\n\n"
            f"🟡 **Normal** check 30m, alert 1h+:\n"
            f"{normal_list}\n\n"
            f"**🔌 PROVIDERS ({total_providers})**\n"
            f"🔵 **Traffic Appeared**:\n"
            f"{appearance_providers_list}\n\n"
            f"🔴 **Critical** (Moneta, Sber, PK):\n"
            f"{critical_providers_list}\n\n"
            f"🟡 **Normal**:\n"
            f"{normal_providers_list}\n\n"
            f"⚪ **Low** (rare traffic):\n"
            f"{low_providers_list}\n\n"
            f"🚨 Configured alerts: {total_alerts}\n\n"
            f"🔧 Debug mode: {'ON' if self.settings.debug_mode else 'OFF'}\n"
            f"📊 Hourly reports: {'ON (every hour at :' + str(self.settings.hourly_report_minute).zfill(2) + ')' if self.settings.hourly_report_enabled else 'OFF'}"
            f"{self.help_footer}"
        )
        
        # Use Alerter.send_startup_notification which implements cooldowns
        try:
            # Pass the detailed rich message to the Alerter so the old format is preserved
            results = await self.alerter.send_startup_notification(info.get('datadog_status', 'OK'), custom_message=message, force=True)
            logger.info("startup_notification_sent", results=results)
        except Exception as e:
            logger.error("startup_notification_error", error=str(e)[:200])
    
    async def _check_datadog_connectivity(self) -> str:
        """Check if Datadog API is accessible"""
        try:
            # Try to fetch a single recent log to verify connectivity
            logs = await self.poller.search_logs(
                query="*",
                from_time="now-1m",
                to_time="now",
                limit=1
            )
            return f"✅ Connected (found {len(logs)} logs)"
        except Exception as e:
            logger.error("datadog_connectivity_check_failed", error=str(e))
            return f"❌ Error: {str(e)[:50]}"
    
    async def _heartbeat_job(self) -> None:
        """
        Heartbeat job with tiered merchant checks:
        - Critical merchants (WhiteBird, Swoosh, Pagsmile, Donatepay): every heartbeat
        - Normal merchants: round-robin, 1 per 30 minutes
        """
        if not self._running:
            return
        
        try:
            logger.debug("heartbeat_job_started")
            
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            now_ts = now_msk.timestamp()
            is_day = 9 <= now_msk.hour < 21
            
            merchants = self.analyzer.get_all_merchants()
            errors_count = 0
            
            # Split merchants by priority
            critical_merchants = [m for m in merchants if m.priority == "critical"]
            normal_merchants = [m for m in merchants if m.priority != "critical"]
            
            merchants_to_check = []
            
            # Always check critical merchants
            for m in critical_merchants:
                merchants_to_check.append(("critical", m))
            
            # Check normal merchants every 30 minutes (round-robin, 1 at a time)
            should_check_normal = (
                self._last_normal_check is None or 
                (now_ts - self._last_normal_check) >= self._normal_check_interval
            )
            
            if should_check_normal and normal_merchants:
                idx = self._merchant_index % len(normal_merchants)
                merchants_to_check.append(("normal", normal_merchants[idx]))
                self._merchant_index = (self._merchant_index + 1) % len(normal_merchants)
                self._last_normal_check = now_ts
            
            # Check selected merchants with delays
            checked_identifiers = []
            for i, (priority, merchant) in enumerate(merchants_to_check):
                if i > 0:
                    await asyncio.sleep(10.0)  # 10 second delay between requests (rate limit friendly)
                
                identifier = merchant.get_identifier()
                try:
                    timeframe = "now-5m" if priority == "critical" else "now-1h"
                    logs = await self.poller.search_logs(
                        query=merchant.get_query(),
                        from_time=timeframe,
                        to_time="now",
                        limit=100
                    )
                    count = len(logs)
                    has_traffic = count > 0
                    # Mark if count hit the limit (means there are more logs)
                    count_exceeded = count >= 100
                    
                    if count >= 10:
                        status = "🟢"
                    elif count >= 1:
                        status = "🟡"
                    else:
                        status = "⚪"
                    
                    self._merchant_status_cache[identifier] = {
                        "name": merchant.name,
                        "priority": priority,
                        "status": status,
                        "count": count,
                        "count_exceeded": count_exceeded,  # True if >=100 (hit limit)
                        "has_traffic": has_traffic,
                        "timestamp": now_msk.isoformat(),
                        "timeframe": timeframe
                    }
                    checked_identifiers.append(identifier)
                    
                except Exception as e:
                    errors_count += 1
                    err_msg = str(e)[:50]
                    if "429" in err_msg:
                        status = "⏳"
                        err_short = "rate limit"
                    else:
                        status = "❌"
                        err_short = err_msg[:20]
                    
                    self._merchant_status_cache[identifier] = {
                        "name": merchant.name,
                        "priority": priority,
                        "status": status,
                        "count": 0,
                        "error": err_short,
                        "timestamp": now_msk.isoformat()
                    }
                    checked_identifiers.append(identifier)
            
            # === Check providers ===
            providers = self.analyzer.get_all_providers()
            checked_provider_names = []
            
            # Split providers by priority
            critical_providers = [p for p in providers if p.priority.value == "critical"]
            normal_providers = [p for p in providers if p.priority.value == "normal"]
            low_providers = [p for p in providers if p.priority.value == "low"]
            
            providers_to_check = []
            
            # Always check critical providers
            for p in critical_providers:
                providers_to_check.append(("critical", p))
            
            # Check normal providers every 30 minutes
            if not hasattr(self, '_last_normal_provider_check'):
                self._last_normal_provider_check = None
            
            normal_provider_interval = 1800  # 30 minutes
            should_check_normal = (
                self._last_normal_provider_check is None or 
                (now_ts - self._last_normal_provider_check) >= normal_provider_interval
            )
            
            if should_check_normal and normal_providers:
                for p in normal_providers:
                    providers_to_check.append(("normal", p))
                self._last_normal_provider_check = now_ts
            
            # Check low providers less frequently (every 2 hours)
            if not hasattr(self, '_last_low_provider_check'):
                self._last_low_provider_check = None
            
            low_provider_interval = 7200  # 2 hours
            should_check_low = (
                self._last_low_provider_check is None or 
                (now_ts - self._last_low_provider_check) >= low_provider_interval
            )
            
            if should_check_low and low_providers:
                for p in low_providers:
                    providers_to_check.append(("low", p))
                self._last_low_provider_check = now_ts
            
            # Check providers with delays
            for i, (priority, provider) in enumerate(providers_to_check):
                await asyncio.sleep(10.0)  # 10 second delay between requests (rate limit friendly)
                
                try:
                    if priority == "critical":
                        timeframe = "now-5m"
                    elif priority == "normal":
                        timeframe = "now-30m"
                    else:  # low
                        timeframe = "now-2h"
                    logs = await self.poller.search_logs(
                        query=f"service:{provider.service_name}",
                        from_time=timeframe,
                        to_time="now",
                        limit=100
                    )
                    count = len(logs)
                    has_traffic = count > 0
                    count_exceeded = count >= 100  # True if hit limit
                    
                    if count >= 10:
                        status = "🟢"
                    elif count >= 1:
                        status = "🟡"
                    else:
                        status = "⚪"
                    
                    self._provider_status_cache[provider.service_name] = {
                        "name": provider.name,
                        "priority": priority,
                        "status": status,
                        "count": count,
                        "count_exceeded": count_exceeded,
                        "has_traffic": has_traffic,
                        "timestamp": now_msk.isoformat(),
                        "timeframe": timeframe
                    }
                    checked_provider_names.append(provider.service_name)
                    
                except Exception as e:
                    errors_count += 1
                    err_msg = str(e)[:50]
                    if "429" in err_msg:
                        status = "⏳"
                        err_short = "rate limit"
                    else:
                        status = "❌"
                        err_short = err_msg[:20]
                    
                    self._provider_status_cache[provider.service_name] = {
                        "name": provider.name,
                        "priority": priority,
                        "status": status,
                        "count": 0,
                        "error": err_short,
                        "timestamp": now_msk.isoformat()
                    }
                    checked_provider_names.append(provider.service_name)
            
            # Build statuses - critical first, then normal
            critical_lines = []
            normal_lines = []
            
            for merchant in merchants:
                identifier = merchant.get_identifier()
                cached = self._merchant_status_cache.get(identifier)
                is_fresh = identifier in checked_identifiers
                fresh_marker = "•" if is_fresh else " "
                
                if cached:
                    if cached.get("error"):
                        line = f" {fresh_marker}{cached['status']} {merchant.name}: {cached['error']}"
                    else:
                        # Show "100+" if count hit the limit
                        count_str = f"{cached['count']}+" if cached.get('count_exceeded') else str(cached['count'])
                        line = f" {fresh_marker}{cached['status']} {merchant.name}: {count_str}"
                else:
                    line = f"  ❓ {merchant.name}: pending"
                
                if merchant.priority == "critical":
                    critical_lines.append(line)
                else:
                    normal_lines.append(line)
            
            # Build provider statuses
            appearance_provider_lines = []
            critical_provider_lines = []
            normal_provider_lines = []
            low_provider_lines = []
            
            for provider in providers:
                cached = self._provider_status_cache.get(provider.service_name)
                is_fresh = provider.service_name in checked_provider_names
                fresh_marker = "•" if is_fresh else " "
                
                if cached:
                    if cached.get("error"):
                        line = f" {fresh_marker}{cached['status']} {provider.name}: {cached['error']}"
                    else:
                        # Show "100+" if count hit the limit
                        count_str = f"{cached['count']}+" if cached.get('count_exceeded') else str(cached['count'])
                        line = f" {fresh_marker}{cached['status']} {provider.name}: {count_str}"
                else:
                    line = f"  ❓ {provider.name}: pending"
                
                if provider.has_alert_type("traffic_appeared"):
                    appearance_provider_lines.append(line)
                elif provider.priority.value == "critical":
                    critical_provider_lines.append(line)
                elif provider.priority.value == "normal":
                    normal_provider_lines.append(line)
                else:  # low
                    low_provider_lines.append(line)
            
            # Get alerts count
            db = await get_database()
            alerts_count = 0
            try:
                recent_alerts = await db.get_recent_alerts(hours=1)
                alerts_count = len(recent_alerts) if recent_alerts else 0
            except Exception:
                pass
            
            # Error warning
            error_warning = ""
            if errors_count > 0:
                error_warning = f"\n⚠️ API Errors: {errors_count}\n"
            
            # Build providers section
            providers_section = ""
            if appearance_provider_lines or critical_provider_lines or normal_provider_lines or low_provider_lines:
                providers_section = "\n\n📦 **Providers:**\n"
                if appearance_provider_lines:
                    providers_section += f"_Traffic appeared:_\n{chr(10).join(appearance_provider_lines)}\n"
                if critical_provider_lines:
                    providers_section += f"_Critical (5m):_\n{chr(10).join(critical_provider_lines)}\n"
                if normal_provider_lines:
                    providers_section += f"_Normal (30m):_\n{chr(10).join(normal_provider_lines)}\n"
                if low_provider_lines:
                    providers_section += f"_Low (2h):_\n{chr(10).join(low_provider_lines)}"
            
            # Build message
            message = (
                f"💓 **Heartbeat** - Service OK\n\n"
                f"⏰ {now_msk.strftime('%Y-%m-%d %H:%M:%S')} MSK\n"
                f"🌓 Period: {('☀️ DAY' if is_day else '🌙 NIGHT')}\n\n"
                f"🏪 **Merchants:**\n"
                f"_Critical (5m check):_\n"
                f"{chr(10).join(critical_lines)}\n\n"
                f"_Normal (30m check):_\n"
                f"{chr(10).join(normal_lines)}"
                f"{providers_section}\n"
                f"{error_warning}\n"
                f"📊 Alerts (last hour): {alerts_count}\n"
                f"_• = just checked_"
                f"{self.help_footer}"
            )
            
            # Send heartbeat
            if self.alerter.slack:
                await self.alerter.slack.send_text(message)
            if self.alerter.telegram:
                await self.alerter.telegram.send_text(message)
            
            logger.debug("heartbeat_job_completed", 
                         critical_checked=len(critical_merchants),
                         normal_checked=1 if should_check_normal and normal_merchants else 0,
                         providers_checked=len(checked_provider_names))
            
        except Exception as e:
            logger.error("heartbeat_job_error", error=str(e))
    
    async def _hourly_report_job(self) -> None:
        """
        Hourly traffic report job with detailed statistics.
        Collects statistics from all merchants for the past hour and sends a summary.
        """
        if not self._running:
            return
        
        try:
            logger.info("hourly_report_started")
            
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            hour_ago_msk = now_msk - timedelta(hours=1)
            is_day = 9 <= now_msk.hour < 21
            
            merchants = self.analyzer.get_all_merchants()
            
            # === 1. Collect merchant stats with conversion ===
            merchant_stats = []
            error_reasons = {}  # top error reasons across merchants
            total_operations = 0
            
            for i, merchant in enumerate(merchants):
                if i > 0:
                    await asyncio.sleep(3.0)
                
                try:
                    # Get all logs for the past hour
                    logs = await self.poller.search_logs(
                        query=f"*{merchant.sa_id}*",
                        from_time="now-1h",
                        to_time="now",
                        limit=1000
                    )
                    
                    count = len(logs)
                    total_operations += count
                    
                    # Analyze statuses
                    successful = 0
                    failed = 0
                    status_breakdown = {}
                    currency_breakdown = {}
                    payment_methods = {}
                    
                    for log in logs:
                        attrs = log.get("attributes", {}).get("attributes", {})
                        msg = log.get("attributes", {}).get("message", "")
                        
                        # Count by status (from message)
                        for st in ["CAPTURED", "DEPOSITED", "COMPLETED", "DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"]:
                            if st in msg.upper():
                                status_breakdown[st] = status_breakdown.get(st, 0) + 1
                                if st in ["CAPTURED", "DEPOSITED", "COMPLETED"]:
                                    successful += 1
                                else:
                                    failed += 1
                                break
                        
                        # Count by currency
                        currency = attrs.get("system_currency", attrs.get("currency", ""))
                        if currency:
                            currency_breakdown[currency] = currency_breakdown.get(currency, 0) + 1
                        
                        # Payment method detection
                        if "SBP" in msg.upper() or "sbp" in str(attrs):
                            payment_methods["SBP"] = payment_methods.get("SBP", 0) + 1
                        elif "CARD" in msg.upper() or "card" in str(attrs):
                            payment_methods["Card"] = payment_methods.get("Card", 0) + 1

                        # Extract short error reason snippets (if present)
                        if "reason" in msg.lower():
                            import re
                            reason_match = re.search(r'reason[=:\"\'\s]+([^,\"\]\)]+)', msg, re.IGNORECASE)
                            if reason_match:
                                reason = reason_match.group(1).strip()[:50]
                                error_reasons[reason] = error_reasons.get(reason, 0) + 1
                    
                    # Calculate conversion
                    total_txn = successful + failed
                    conversion = (successful / total_txn * 100) if total_txn > 0 else 0
                    
                    merchant_stats.append({
                        "name": merchant.name,
                        "sa_id": merchant.sa_id,
                        "count": count,
                        "successful": successful,
                        "failed": failed,
                        "conversion": conversion,
                        "status_breakdown": status_breakdown,
                        "currencies": currency_breakdown,
                        "payment_methods": payment_methods,
                        "status_emoji": "🟢" if conversion >= 90 else ("🟡" if conversion >= 70 else "🔴" if total_txn > 0 else "⚪")
                    })
                    
                except Exception as e:
                    logger.error("merchant_stats_error", merchant=merchant.name, error=str(e))
                    merchant_stats.append({
                        "name": merchant.name,
                        "sa_id": merchant.sa_id,
                        "count": 0,
                        "error": str(e)[:50],
                        "status_emoji": "❌"
                    })
            
            # === 2. Get conversion stats using dedicated method ===
            try:
                conversion_data = await self.poller.get_conversion_stats(
                    from_time="now-1h",
                    to_time="now"
                )
                
                global_stats = conversion_data.get("global", {})
                global_success = global_stats.get("success", 0)
                global_errors = global_stats.get("by_error_type", {})
                global_total_errors = global_stats.get("failed", 0)
                global_total = global_stats.get("total", 0)
                global_conversion = global_stats.get("conversion", 0)
                
                provider_stats = conversion_data.get("by_provider", {})
                
            except Exception as e:
                logger.warning("conversion_stats_failed", error=str(e))
                global_success = 0
                global_errors = {}
                global_total_errors = 0
                global_total = 0
                global_conversion = 0
                provider_stats = {}
            
            # === 3. Get trend from cache ===
            cache = await get_cache()
            prev_stats = None
            try:
                prev_data = await cache.get("hourly_report_prev")
                if prev_data:
                    prev_stats = prev_data
            except Exception:
                pass
            
            # Calculate trend
            trend_emoji = ""
            trend_text = ""
            if prev_stats and prev_stats.get("conversion"):
                prev_conv = prev_stats["conversion"]
                diff = global_conversion - prev_conv
                if diff > 2:
                    trend_emoji = "📈"
                    trend_text = f"+{diff:.1f}%"
                elif diff < -2:
                    trend_emoji = "📉"
                    trend_text = f"{diff:.1f}%"
                else:
                    trend_emoji = "➡️"
                    trend_text = "stable"
            
            # Save current stats for next hour
            try:
                await cache.set("hourly_report_prev", {
                    "conversion": global_conversion,
                    "total": global_total,
                    "success": global_success,
                    "errors": global_errors,
                    "timestamp": now_msk.isoformat()
                }, ttl=7200)  # 2 hours
            except Exception:
                pass
            
            # === 4. Get alerts count ===
            db = await get_database()
            try:
                recent_alerts = await db.get_recent_alerts(hours=1)
                alerts_count = len(recent_alerts) if recent_alerts else 0
            except Exception:
                alerts_count = 0
            
            # === 5. Build report message ===
            period_str = f"{hour_ago_msk.strftime('%H:%M')}-{now_msk.strftime('%H:%M')} MSK"
            
            # Global stats section
            message = (
                f"📊 **Hourly Traffic Report**\n\n"
                f"⏰ Period: {period_str}\n"
                f"📅 {now_msk.strftime('%Y-%m-%d')}\n"
                f"🌓 Mode: {('☀️ DAY' if is_day else '🌙 NIGHT')}\n\n"
            )
            
            # Conversion with trend
            conv_emoji = "🟢" if global_conversion >= 90 else ("🟡" if global_conversion >= 70 else "🔴")
            message += f"💰 **Global Conversion: {conv_emoji} {global_conversion:.1f}%**"
            if trend_text:
                message += f" {trend_emoji} {trend_text}"
            message += f"\n   ✅ Success: {global_success:,} | ❌ Failed: {global_total_errors:,} | 📦 Total: {global_total:,}\n\n"
            
            # Error breakdown
            if global_total_errors > 0:
                message += "🔴 **Error Breakdown:**\n"
                for err_type, count in sorted(global_errors.items(), key=lambda x: x[1], reverse=True):
                    if count > 0:
                        pct = (count / global_total_errors * 100)
                        bar = "█" * int(pct / 10) + "░" * (10 - int(pct / 10))
                        message += f"   {err_type}: {count:,} ({pct:.0f}%) {bar}\n"
                message += "\n"
            
            # Provider stats with error types (new format from get_conversion_stats)
            message += "🏦 **By Provider:**\n"
            if provider_stats:
                for prov, stats in sorted(provider_stats.items(), key=lambda x: x[1].get("total", 0), reverse=True):
                    prov_total = stats.get("total", 0)
                    prov_success = stats.get("success", 0)
                    prov_failed = stats.get("failed", 0)
                    prov_rate = stats.get("conversion", 0)
                    
                    if prov_total == 0:
                        prov_emoji = "🔴"  # No traffic
                    else:
                        prov_emoji = "🟢" if prov_rate >= 90 else ("🟡" if prov_rate >= 70 else "🔴")
                    
                    message += f"   {prov_emoji} **{prov}**: {prov_rate:.0f}% ({prov_success}/{prov_total})"
                    
                    # Show top error type for this provider
                    by_error = stats.get("by_error_type", {})
                    if by_error:
                        top_err = max(by_error.items(), key=lambda x: x[1])
                        message += f" | {top_err[0]}: {top_err[1]}"
                    message += "\n"
            else:
                message += "   _No provider data available_\n"
            message += "\n"
            
            # Merchant traffic (incoming requests - SA_ID logs don't have final statuses)
            message += "👥 **Merchant Traffic (incoming):**\n"
            active_merchants = [m for m in merchant_stats if m.get("count", 0) > 0]
            inactive_merchants = [m for m in merchant_stats if m.get("count", 0) == 0 and "error" not in m]
            
            if active_merchants:
                for m in sorted(active_merchants, key=lambda x: x.get("count", 0), reverse=True):
                    # Show payment methods and currencies if detected
                    extras = []
                    if m.get("payment_methods"):
                        pm_str = ", ".join([f"{k}:{v}" for k, v in m["payment_methods"].items()])
                        extras.append(pm_str)
                    if m.get("currencies"):
                        curr_str = ", ".join([f"{k}:{v}" for k, v in list(m["currencies"].items())[:2]])
                        extras.append(curr_str)
                    
                    extra_info = f" | {' | '.join(extras)}" if extras else ""
                    message += f"   🟢 **{m['name']}**: {m['count']} requests{extra_info}\n"
            
            if inactive_merchants:
                inactive_names = ", ".join([m['name'] for m in inactive_merchants[:5]])
                if len(inactive_merchants) > 5:
                    inactive_names += f" +{len(inactive_merchants) - 5} more"
                message += f"   ⚪ No traffic: {inactive_names}\n"
            
            # Show errors from merchant stats if any
            error_merchants = [m for m in merchant_stats if "error" in m]
            if error_merchants:
                for m in error_merchants:
                    message += f"   ❌ **{m['name']}**: {m.get('error', 'error')}\n"
            message += "\n"
            
            # Top error reasons (if any)
            if error_reasons:
                message += "⚡ **Top Error Patterns:**\n"
                for reason, count in sorted(error_reasons.items(), key=lambda x: x[1], reverse=True)[:5]:
                    message += f"   • {reason}: {count}\n"
                message += "\n"
            
            # Alerts section
            message += f"🚨 **Alerts triggered:** {alerts_count}\n\n"
            
            # === LOG ERRORS SECTION (status:error) ===
            # Fetch fresh log error data for report
            try:
                log_error_data = await self.poller.count_error_logs(
                    from_time="now-1h",
                    to_time="now",
                    limit=1000
                )
                log_error_total = log_error_data.get("total_errors", 0)
                log_error_by_service = log_error_data.get("by_service", {})
                log_error_exceeded = log_error_total >= 1000  # Hit the limit - there are MORE errors!
                
                # Update cache
                self._error_log_cache = {
                    "total": log_error_total,
                    "by_service": log_error_by_service,
                    "samples": log_error_data.get("sample_errors", []),
                    "timestamp": now_msk.isoformat(),
                    "window": "1h",
                    "exceeded": log_error_exceeded
                }
                
                if log_error_total > 0:
                    # CRITICAL if hit limit (1000+) OR above threshold
                    is_critical = log_error_exceeded or log_error_total >= self.settings.log_error_critical_threshold
                    is_warning = log_error_total >= self.settings.log_error_warning_threshold
                    
                    if is_critical:
                        error_emoji = "🔥"
                    elif is_warning:
                        error_emoji = "🟡"
                    else:
                        error_emoji = "⚪"
                    
                    # Show 1000+ if hit limit
                    count_str = f"{log_error_total:,}+" if log_error_exceeded else f"{log_error_total:,}"
                    message += f"📋 **Log Errors (status:error): {error_emoji} {count_str}**\n"
                    
                    if log_error_exceeded:
                        message += f"   ⚠️ _Hit 1000 limit - actual count is HIGHER!_\n"
                    
                    # Show top services by error count
                    sorted_services = sorted(log_error_by_service.items(), key=lambda x: x[1]["count"], reverse=True)[:5]
                    for svc, data in sorted_services:
                        count = data["count"]
                        message += f"   • `{svc}`: {count:,}\n"
                    
                    # Show sample errors
                    samples = log_error_data.get("sample_errors", [])[:2]
                    if samples:
                        message += "   _Samples:_\n"
                        for s in samples:
                            msg = s.get("message", "")[:80]
                            message += f"   `{msg}...`\n"
                    message += "\n"
                else:
                    message += "📋 **Log Errors (status:error):** ✅ 0 errors\n\n"
                    
            except Exception as e:
                logger.warning("log_error_fetch_in_report_failed", error=str(e))
                message += "📋 **Log Errors:** ⚠️ _Unable to fetch_\n\n"
            
            # === INFRASTRUCTURE MONITORS SECTION ===
            monitor_alert_count = 0
            monitor_warn_count = 0
            try:
                monitor_status = await self.poller.get_monitor_status()
                monitor_total = monitor_status.get("total", 0)
                monitor_by_status = monitor_status.get("by_status", {})
                
                monitor_alert_count = monitor_by_status.get("Alert", 0)
                monitor_warn_count = monitor_by_status.get("Warn", 0)
                monitor_ok_count = monitor_by_status.get("OK", 0)
                monitor_no_data = monitor_by_status.get("No Data", 0)
                
                alerting_monitors = monitor_status.get("alerting", [])
                warning_monitors = monitor_status.get("warning", [])
                
                if monitor_alert_count > 0:
                    message += f"🖥️ **Monitors: 🔴 {monitor_alert_count} ALERTING** (of {monitor_total})\n"
                    for mon in alerting_monitors[:5]:
                        name = mon.get("name", "?")[:50]
                        message += f"   • `{name}`\n"
                elif monitor_warn_count > 0:
                    message += f"🖥️ **Monitors: 🟠 {monitor_warn_count} Warning** (of {monitor_total})\n"
                    for mon in warning_monitors[:3]:
                        name = mon.get("name", "?")[:50]
                        message += f"   • `{name}`\n"
                elif monitor_total > 0:
                    message += f"🖥️ **Monitors:** ✅ All OK ({monitor_ok_count}/{monitor_total} monitors)\n"
                else:
                    message += "🖥️ **Monitors:** ⚠️ _No monitors found_\n"
                message += "\n"
                
            except Exception as e:
                logger.warning("monitor_fetch_in_report_failed", error=str(e))
                message += "🖥️ **Monitors:** ⚠️ _Unable to fetch_\n\n"
            
            # Add health assessment
            # IMPORTANT: Block OK status if there are many log errors or alerting monitors!
            has_high_log_errors = self._has_high_error_count()
            log_error_count = self._error_log_cache.get("total", 0) if self._error_log_cache else 0
            log_exceeded = self._error_log_cache.get("exceeded", False) if self._error_log_cache else False
            has_monitor_alerts = monitor_alert_count > 0
            has_monitor_warnings = monitor_warn_count > 0
            
            # If we hit 1000 limit, assume it's CRITICAL (could be millions!)
            if log_exceeded:
                message += f"🔥 **Status: LOG ERRORS CRITICAL** - {log_error_count:,}+ errors (hit limit)! INVESTIGATE IMMEDIATELY!"
            elif has_high_log_errors:
                message += f"🔥 **Status: LOG ERRORS CRITICAL** - {log_error_count:,} errors in logs! Check system health!"
            elif has_monitor_alerts:
                message += f"🔥 **Status: INFRA ALERT** - {monitor_alert_count} monitors alerting! Check infrastructure!"
            elif global_total == 0:
                message += "🔴 **Status: NO PAYMENT DATA** - Check provider connectivity!"
            elif global_conversion >= 90 and log_error_count < self.settings.log_error_warning_threshold and not has_monitor_warnings:
                message += "🟢 **Status: EXCELLENT** - All systems operating normally"
            elif global_conversion >= 80:
                if log_error_count >= self.settings.log_error_warning_threshold:
                    message += f"🟡 **Status: GOOD** - But {log_error_count:,} log errors detected"
                elif has_monitor_warnings:
                    message += f"🟡 **Status: GOOD** - But {monitor_warn_count} monitor warnings"
                else:
                    message += "🟡 **Status: GOOD** - Minor issues detected"
            elif global_conversion >= 70:
                message += "🟠 **Status: DEGRADED** - Multiple issues detected"
            else:
                message += "🔴 **Status: CRITICAL** - Major conversion issues!"
            
            message += f"\n\n_Next report at {(now_msk + timedelta(hours=1)).strftime('%H:%M')} MSK_"
            message += self.help_footer
            
            # Send report to all channels
            if self.alerter.slack:
                await self.alerter.slack.send_text(message)
            if self.alerter.telegram:
                await self.alerter.telegram.send_text(message)
            
            logger.info(
                "hourly_report_sent",
                total_ops=total_operations,
                global_conversion=global_conversion,
                global_success=global_success,
                global_errors=global_total_errors,
                providers=len(provider_stats),
                alerts=alerts_count
            )
            
        except Exception as e:
            logger.error("hourly_report_error", error=str(e))
    
    async def _conversion_monitor_job(self) -> None:
        """
        Periodic job to monitor conversion and trigger alerts.
        Runs every N minutes (default 15).
        """
        if not self._running:
            return
        
        logger.debug("conversion_monitor_started")
        
        try:
            msk_tz = timezone(timedelta(hours=3))
            now_msk = datetime.now(msk_tz)
            
            # Check window based on interval (e.g., 15m -> check last 30m)
            check_window = f"{self.settings.conversion_alert_interval * 2}m"
            
            merchants = self.analyzer.get_all_merchants()
            alerts_to_send = []
            
            # Track global stats
            global_success = 0
            global_failed = 0
            error_counts = {}  # {merchant_name: error_count}
            low_conversion_merchants = []  # Merchants with low conversion
            
            for i, merchant in enumerate(merchants):
                if i > 0:
                    await asyncio.sleep(2.0)  # Rate limit
                
                try:
                    query = merchant.get_query() if hasattr(merchant, 'get_query') else f"*{merchant.sa_id}*"
                    logs = await self.poller.search_logs(
                        query=query,
                        from_time=f"now-{check_window}",
                        to_time="now",
                        limit=500
                    )
                    
                    success = 0
                    failed = 0
                    
                    for log in logs:
                        msg = log.get("attributes", {}).get("message", "").upper()
                        
                        if any(s in msg for s in ["CAPTURED", "DEPOSITED", "COMPLETED", "SUCCESS"]):
                            success += 1
                        elif any(f in msg for f in ["DECLINED", "FAILED", "EXPIRED", "REJECTED", "CANCELED"]):
                            failed += 1
                    
                    global_success += success
                    global_failed += failed
                    total = success + failed
                    
                    if total > 0:
                        conversion = (success / total * 100)
                        error_counts[merchant.name] = failed
                        
                        # Check for low conversion
                        if conversion < self.settings.conversion_critical_threshold:
                            low_conversion_merchants.append({
                                "name": merchant.name,
                                "conversion": conversion,
                                "success": success,
                                "failed": failed,
                                "total": total,
                                "level": "critical"
                            })
                        elif conversion < self.settings.conversion_warning_threshold:
                            low_conversion_merchants.append({
                                "name": merchant.name,
                                "conversion": conversion,
                                "success": success,
                                "failed": failed,
                                "total": total,
                                "level": "warning"
                            })
                            
                except Exception as e:
                    logger.warning("conversion_check_merchant_error", merchant=merchant.name, error=str(e))
            
            # Check for global conversion alert
            global_total = global_success + global_failed
            global_conversion = (global_success / global_total * 100) if global_total > 0 else 100
            
            # Send alerts if thresholds exceeded
            if low_conversion_merchants or global_conversion < self.settings.conversion_warning_threshold:
                # Group by severity
                critical_merchants = [m for m in low_conversion_merchants if m["level"] == "critical"]
                warning_merchants = [m for m in low_conversion_merchants if m["level"] == "warning"]
                
                message_lines = [
                    f"⚠️ **Conversion Alert** ({check_window} window)\n",
                    f"📅 {now_msk.strftime('%Y-%m-%d %H:%M')} MSK\n"
                ]
                
                # Global status
                global_emoji = "🟢" if global_conversion >= 90 else ("🟡" if global_conversion >= 70 else "🔴")
                message_lines.append(f"\n{global_emoji} **Global: {global_conversion:.1f}%** ({global_success}/{global_total})")
                
                # Critical merchants
                if critical_merchants:
                    message_lines.append(f"\n\n🔴 **CRITICAL** (<{self.settings.conversion_critical_threshold}%):")
                    for m in sorted(critical_merchants, key=lambda x: x["conversion"]):
                        message_lines.append(f"  • {m['name']}: {m['conversion']:.1f}% ({m['success']}/{m['total']})")
                
                # Warning merchants
                if warning_merchants:
                    message_lines.append(f"\n\n🟡 **WARNING** (<{self.settings.conversion_warning_threshold}%):")
                    for m in sorted(warning_merchants, key=lambda x: x["conversion"]):
                        message_lines.append(f"  • {m['name']}: {m['conversion']:.1f}% ({m['success']}/{m['total']})")
                
                # Error spike detection
                high_error_merchants = [
                    (name, cnt) for name, cnt in error_counts.items() 
                    if cnt >= self.settings.error_spike_threshold
                ]
                if high_error_merchants:
                    message_lines.append(f"\n\n❌ **Error Spikes** (>{self.settings.error_spike_threshold}):")
                    for name, cnt in sorted(high_error_merchants, key=lambda x: -x[1]):
                        message_lines.append(f"  • {name}: {cnt} errors")
                
                message_lines.append(f"\n\n_Thresholds: Critical <{self.settings.conversion_critical_threshold}% | Warning <{self.settings.conversion_warning_threshold}%_")
                
                message = "\n".join(message_lines)
                
                # Send to Telegram
                if self.alerter.telegram:
                    await self.alerter.telegram.send_message(message)
                
                logger.warning(
                    "conversion_alert_triggered",
                    global_conversion=global_conversion,
                    critical_count=len(critical_merchants),
                    warning_count=len(warning_merchants),
                    error_spikes=len(high_error_merchants)
                )
            else:
                logger.debug(
                    "conversion_monitor_ok",
                    global_conversion=global_conversion,
                    merchants_checked=len(merchants)
                )
                
        except Exception as e:
            logger.error("conversion_monitor_error", error=str(e))
    
    async def stop(self) -> None:
        """Stop the service"""
        self._running = False
        
        if self.scheduler:
            self.scheduler.shutdown(wait=False)
        
        if self.poller:
            await self.poller.close()
        
        if self.alerter:
            await self.alerter.close()
        
        db = await get_database()
        await db.close()
        
        cache = await get_cache()
        await cache.close()
        
        logger.info("service_stopped")


# Global service instance
service: Optional[AlertingService] = None


async def main():
    """Main entry point"""
    global service
    
    settings = get_settings()
    
    logger.info(
        "dd_alerting_starting",
        api_port=settings.api_port,
        poll_interval=settings.poll_interval_seconds
    )
    
    # Create and initialize service
    service = AlertingService()
    await service.init()
    
    # Start background service
    await service.start()
    
    # Setup signal handlers (Unix only)
    if sys.platform != "win32":
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(
                sig,
                lambda: asyncio.create_task(shutdown())
            )
    
    # Run API server
    config = uvicorn.Config(
        app,
        host=settings.api_host,
        port=settings.api_port,
        log_level=settings.log_level.lower()
    )
    
    server = uvicorn.Server(config)
    await server.serve()


async def shutdown():
    """Graceful shutdown"""
    logger.info("shutdown_requested")
    
    if service:
        await service.stop()
    
    # Get all tasks and cancel
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    
    for task in tasks:
        task.cancel()
    
    await asyncio.gather(*tasks, return_exceptions=True)
    
    asyncio.get_event_loop().stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("keyboard_interrupt")
    except Exception as e:
        logger.error("fatal_error", error=str(e))
        sys.exit(1)
