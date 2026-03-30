"""
Rule Analyzer

Evaluates rules against log data and decides when to trigger alerts.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any, TYPE_CHECKING
import structlog

from ..models import Alert, AlertSeverity, AlertStatus, RuleConfig, RuleType, Merchant, Provider
from ..config import get_settings

if TYPE_CHECKING:
    from .poller import DatadogPoller
    from ..storage.cache import AlertCache

logger = structlog.get_logger(__name__)


class RuleAnalyzer:
    """Analyzes logs against rules and generates alerts"""
    
    def __init__(
        self,
        poller: "DatadogPoller",
        cache: Optional["AlertCache"] = None
    ):
        self.poller = poller
        self.cache = cache
        self._rules: List[RuleConfig] = []
        self._merchants: Dict[str, Merchant] = {}
        self._providers: Dict[str, Provider] = {}
    
    def register_rule(self, rule: RuleConfig) -> None:
        """Register a rule"""
        self._rules.append(rule)
        logger.info("rule_registered", rule_id=rule.id, rule_type=rule.type.value)
    
    def register_merchant(self, merchant: Merchant) -> None:
        """Register a merchant"""
        self._merchants[merchant.sa_id] = merchant
        logger.info("merchant_registered", sa_id=merchant.sa_id, name=merchant.name)
    
    def register_provider(self, provider: Provider) -> None:
        """Register a provider"""
        self._providers[provider.service_name] = provider
        logger.info("provider_registered", service=provider.service_name, name=provider.name)
    
    def load_rules(self, rules: List[RuleConfig]) -> None:
        """Load multiple rules"""
        self._rules = rules
        logger.info("rules_loaded", count=len(rules))
    
    def load_merchants(self, merchants: List[Merchant]) -> None:
        """Load multiple merchants"""
        self._merchants = {m.sa_id: m for m in merchants}
        logger.info("merchants_loaded", count=len(merchants))
    
    def load_providers(self, providers: List[Provider]) -> None:
        """Load multiple providers"""
        self._providers = {p.service_name: p for p in providers}
        logger.info("providers_loaded", count=len(providers))
    
    def get_all_rules(self) -> List[RuleConfig]:
        """Get all registered rules"""
        return self._rules.copy()
    
    def get_all_merchants(self) -> List[Merchant]:
        """Get all registered merchants"""
        return list(self._merchants.values())
    
    def get_all_providers(self) -> List[Provider]:
        """Get all registered providers"""
        return list(self._providers.values())
    
    async def evaluate_rule(
        self,
        rule: RuleConfig,
        merchant: Optional[Merchant] = None
    ) -> Optional[Alert]:
        """
        Evaluate a single rule.
        
        Args:
            rule: Rule configuration
            merchant: Optional merchant context
        
        Returns:
            Alert if rule triggered, None otherwise
        """
        if not rule.enabled:
            return None
        
        # Check cooldown
        if self.cache:
            rule_key = f"{rule.id}:{merchant.sa_id if merchant else 'global'}"
            if await self.cache.is_in_cooldown(rule_key):
                logger.debug("rule_in_cooldown", rule_id=rule.id)
                return None
        
        sa_id = merchant.sa_id if merchant else rule.sa_id
        
        # Parse timeframe
        timeframe_minutes = self._parse_timeframe(rule.timeframe)
        
        alert = None
        
        if rule.type == RuleType.NO_TRAFFIC:
            alert = await self._evaluate_no_traffic(rule, sa_id, timeframe_minutes, merchant)
        
        elif rule.type == RuleType.ERROR_SPIKE:
            alert = await self._evaluate_error_spike(rule, sa_id, timeframe_minutes, merchant)
        
        elif rule.type == RuleType.SPECIFIC_ERROR:
            alert = await self._evaluate_specific_error(rule, sa_id, timeframe_minutes, merchant)
        
        elif rule.type == RuleType.CUSTOM_QUERY:
            alert = await self._evaluate_custom_query(rule, sa_id, timeframe_minutes, merchant)
        
        elif rule.type == RuleType.LATENCY:
            alert = await self._evaluate_latency(rule, timeframe_minutes, merchant)
        
        if alert and self.cache:
            # Set cooldown
            rule_key = f"{rule.id}:{sa_id or 'global'}"
            await self.cache.set_cooldown(rule_key, rule.cooldown_minutes * 60)
        
        return alert
    
    async def _evaluate_no_traffic(
        self,
        rule: RuleConfig,
        sa_id: Optional[str],
        timeframe_minutes: int,
        merchant: Optional[Merchant]
    ) -> Optional[Alert]:
        """Evaluate no traffic rule"""
        if not sa_id:
            logger.warning("no_traffic_rule_missing_sa_id", rule_id=rule.id)
            return None
        
        traffic = await self.poller.check_traffic(sa_id, timeframe_minutes)
        
        if traffic["has_traffic"]:
            logger.debug("no_traffic_rule_ok", sa_id=sa_id, log_count=traffic["log_count"])
            return None
        
        # No traffic - create alert
        severity = self._get_severity(rule, merchant)
        merchant_name = merchant.name if merchant else sa_id
        
        alert = Alert(
            rule_id=rule.id or f"no_traffic_{sa_id}",
            rule_type=RuleType.NO_TRAFFIC.value,
            sa_id=sa_id,
            merchant_name=merchant_name,
            severity=severity,
            title=f"No Traffic - {merchant_name}",
            message=f"No logs detected for Settlement Account `{sa_id}` in the last {timeframe_minutes} minutes.\n\nThis may indicate:\n- Service is down\n- Integration issues\n- No incoming traffic from client",
            query=f'*{sa_id}*',
            log_count=0,
            tags=rule.tags + (merchant.tags if merchant else [])
        )
        
        logger.warning(
            "no_traffic_alert_triggered",
            sa_id=sa_id,
            merchant=merchant_name,
            timeframe_minutes=timeframe_minutes
        )
        
        return alert
    
    async def _evaluate_error_spike(
        self,
        rule: RuleConfig,
        sa_id: Optional[str],
        timeframe_minutes: int,
        merchant: Optional[Merchant]
    ) -> Optional[Alert]:
        """Evaluate error spike rule"""
        threshold = rule.threshold or 10
        
        error_logs = await self.poller.get_error_logs(
            sa_id=sa_id,
            timeframe_minutes=timeframe_minutes,
            limit=threshold + 10
        )
        
        error_count = len(error_logs)
        
        if error_count <= threshold:
            logger.debug("error_spike_rule_ok", sa_id=sa_id, error_count=error_count, threshold=threshold)
            return None
        
        # Error spike detected
        severity = self._get_severity(rule, merchant)
        target_name = merchant.name if merchant else (sa_id or "All Services")
        
        # Extract sample errors
        sample_messages = []
        for log in error_logs[:3]:
            fields = self.poller.extract_log_fields(log)
            msg = fields["message"][:200] + "..." if len(fields["message"]) > 200 else fields["message"]
            sample_messages.append(f"- {msg}")
        
        alert = Alert(
            rule_id=rule.id or f"error_spike_{sa_id or 'global'}",
            rule_type=RuleType.ERROR_SPIKE.value,
            sa_id=sa_id,
            merchant_name=merchant.name if merchant else None,
            severity=severity,
            title=f"Error Spike - {target_name}",
            message=f"Detected {error_count} errors in the last {timeframe_minutes} minutes (threshold: {threshold}).\n\n**Sample errors:**\n" + "\n".join(sample_messages),
            query=rule.get_query(sa_id),
            log_count=error_count,
            sample_logs=error_logs[:5],
            tags=rule.tags + (merchant.tags if merchant else [])
        )
        
        logger.warning(
            "error_spike_alert_triggered",
            sa_id=sa_id,
            error_count=error_count,
            threshold=threshold
        )
        
        return alert
    
    async def _evaluate_specific_error(
        self,
        rule: RuleConfig,
        sa_id: Optional[str],
        timeframe_minutes: int,
        merchant: Optional[Merchant]
    ) -> Optional[Alert]:
        """Evaluate specific error pattern rule"""
        if not rule.error_patterns:
            logger.warning("specific_error_rule_no_patterns", rule_id=rule.id)
            return None
        
        error_logs = await self.poller.get_error_logs(
            sa_id=sa_id,
            error_patterns=rule.error_patterns,
            timeframe_minutes=timeframe_minutes,
            limit=50
        )
        
        threshold = rule.threshold or 1
        
        if len(error_logs) < threshold:
            return None
        
        severity = self._get_severity(rule, merchant)
        target_name = merchant.name if merchant else (sa_id or "All Services")
        
        alert = Alert(
            rule_id=rule.id or f"specific_error_{sa_id or 'global'}",
            rule_type=RuleType.SPECIFIC_ERROR.value,
            sa_id=sa_id,
            merchant_name=merchant.name if merchant else None,
            severity=severity,
            title=f"Specific Error Detected - {target_name}",
            message=f"Found {len(error_logs)} logs matching patterns: {', '.join(rule.error_patterns)}\n\nTimeframe: {timeframe_minutes} minutes",
            query=rule.get_query(sa_id),
            log_count=len(error_logs),
            sample_logs=error_logs[:5],
            tags=rule.tags + (merchant.tags if merchant else [])
        )
        
        logger.warning(
            "specific_error_alert_triggered",
            sa_id=sa_id,
            patterns=rule.error_patterns,
            log_count=len(error_logs)
        )
        
        return alert
    
    async def _evaluate_custom_query(
        self,
        rule: RuleConfig,
        sa_id: Optional[str],
        timeframe_minutes: int,
        merchant: Optional[Merchant]
    ) -> Optional[Alert]:
        """Evaluate custom query rule"""
        query = rule.get_query(sa_id)
        
        logs = await self.poller.search_logs(
            query,
            from_time=f"now-{timeframe_minutes}m",
            limit=100
        )
        
        threshold = rule.threshold or 0
        
        # Custom query alerts if count > threshold (spike detection)
        # Or if count < threshold (no data detection) based on rule config
        should_alert = len(logs) > threshold if threshold > 0 else len(logs) == 0
        
        if not should_alert:
            return None
        
        severity = self._get_severity(rule, merchant)
        target_name = merchant.name if merchant else (sa_id or "Custom Query")
        
        alert = Alert(
            rule_id=rule.id or "custom_query",
            rule_type=RuleType.CUSTOM_QUERY.value,
            sa_id=sa_id,
            merchant_name=merchant.name if merchant else None,
            severity=severity,
            title=f"Custom Alert - {rule.name}",
            message=f"{rule.description or 'Custom query alert triggered.'}\n\nLogs found: {len(logs)}\nThreshold: {threshold}\nQuery: `{query}`",
            query=query,
            log_count=len(logs),
            sample_logs=logs[:5],
            tags=rule.tags + (merchant.tags if merchant else [])
        )
        
        logger.warning(
            "custom_query_alert_triggered",
            rule_name=rule.name,
            log_count=len(logs),
            threshold=threshold
        )
        
        return alert
    
    async def _evaluate_latency(
        self,
        rule: RuleConfig,
        timeframe_minutes: int,
        merchant: Optional[Merchant]
    ) -> Optional[Alert]:
        """
        Evaluate latency rule.
        
        Latency rules use a custom query that filters for slow requests.
        The query should include duration filter like @duration:>1000000000 (nanoseconds)
        """
        if not rule.query:
            logger.warning("latency_rule_missing_query", rule_id=rule.id)
            return None
        
        # Execute the latency query
        logs = await self.poller.search_logs(
            rule.query,
            from_time=f"now-{timeframe_minutes}m",
            limit=100
        )
        
        threshold = rule.threshold or 1
        
        if len(logs) < threshold:
            logger.debug(
                "latency_rule_ok",
                rule_id=rule.id,
                slow_requests=len(logs),
                threshold=threshold
            )
            return None
        
        # Latency spike detected
        severity = self._get_severity(rule, merchant)
        service_name = rule.service or "Unknown Service"
        
        # Extract duration info from sample logs
        sample_info = []
        for log in logs[:5]:
            fields = self.poller.extract_log_fields(log)
            duration_ns = fields.get("duration", 0)
            if duration_ns:
                duration_s = duration_ns / 1_000_000_000
                sample_info.append(f"- {duration_s:.2f}s: {fields.get('path', 'N/A')}")
            else:
                sample_info.append(f"- {fields.get('message', 'N/A')[:100]}")
        
        alert = Alert(
            rule_id=rule.id or f"latency_{service_name}",
            rule_type=RuleType.LATENCY.value,
            sa_id=rule.sa_id,
            merchant_name=merchant.name if merchant else None,
            severity=severity,
            title=f"⏱️ Slow Requests - {rule.name}",
            message=(
                f"Detected {len(logs)} slow requests in the last {timeframe_minutes} minutes.\n\n"
                f"**Service:** `{service_name}`\n"
                f"**Threshold:** {threshold} slow requests\n"
                f"**Description:** {rule.description or 'N/A'}\n\n"
                f"**Sample slow requests:**\n" + "\n".join(sample_info)
            ),
            query=rule.query,
            log_count=len(logs),
            sample_logs=logs[:5],
            tags=rule.tags + (merchant.tags if merchant else [])
        )
        
        logger.warning(
            "latency_alert_triggered",
            rule_id=rule.id,
            service=service_name,
            slow_requests=len(logs),
            threshold=threshold
        )
        
        return alert
    
    async def run_all_rules(self) -> List[Alert]:
        """
        Run all registered rules.
        
        Returns:
            List of triggered alerts
        """
        alerts = []
        
        # Global rules (no specific merchant)
        for rule in self._rules:
            if rule.sa_id:
                # Rule has specific SA
                merchant = self._merchants.get(rule.sa_id)
                alert = await self.evaluate_rule(rule, merchant)
                if alert:
                    alerts.append(alert)
            else:
                # Global rule - run for all merchants if applicable
                alert = await self.evaluate_rule(rule, None)
                if alert:
                    alerts.append(alert)
        
        # Merchant-specific rules
        for merchant in self._merchants.values():
            if not merchant.enabled:
                continue
            
            for alert_config in merchant.alerts:
                if not alert_config.enabled:
                    continue
                
                # Create rule from merchant config
                rule = RuleConfig(
                    id=f"{merchant.sa_id}_{alert_config.type}",
                    name=f"{merchant.name} - {alert_config.type}",
                    type=RuleType(alert_config.type),
                    enabled=True,
                    sa_id=merchant.sa_id,
                    threshold=alert_config.threshold,
                    timeframe=alert_config.timeframe or "15m",
                    error_patterns=alert_config.error_patterns,
                    notify=alert_config.notify or merchant.notify_default,
                    tags=merchant.tags,
                    severity=alert_config.severity or merchant.get_severity(alert_config.type)
                )
                
                alert = await self.evaluate_rule(rule, merchant)
                if alert:
                    alerts.append(alert)
        
        # Provider-specific rules (partner adapters)
        for provider in self._providers.values():
            if not provider.enabled:
                continue
            
            for alert_config in provider.alerts:
                if not alert_config.enabled:
                    continue
                
                # Build query for provider
                provider_query = provider.get_query()
                
                # Create rule from provider config
                rule = RuleConfig(
                    id=f"{provider.service_name}_{alert_config.type}",
                    name=f"{provider.name} - {alert_config.type}",
                    type=RuleType(alert_config.type),
                    enabled=True,
                    service=provider.service_name,
                    query=provider_query if alert_config.type == "no_traffic" else None,
                    threshold=alert_config.change_percent,  # For traffic_change
                    timeframe=alert_config.timeframe or "15m",
                    notify=alert_config.notify or [],
                    tags=provider.tags,
                    severity=alert_config.severity or "warning"
                )
                
                alert = await self._evaluate_provider_alert(provider, alert_config, rule)
                if alert:
                    alerts.append(alert)
        
        logger.info("rules_evaluation_complete", total_rules=len(self._rules), alerts_triggered=len(alerts))
        
        return alerts
    
    async def _evaluate_provider_alert(
        self,
        provider: Provider,
        alert_config,
        rule: RuleConfig
    ) -> Optional[Alert]:
        """Evaluate a provider-specific alert"""
        timeframe_minutes = self._parse_timeframe(alert_config.timeframe or "15m")
        
        # Check cooldown
        if self.cache:
            rule_key = f"{provider.service_name}:{alert_config.type}"
            if await self.cache.is_in_cooldown(rule_key):
                logger.debug("provider_rule_in_cooldown", provider=provider.service_name)
                return None
        
        if alert_config.type == "no_traffic":
            return await self._evaluate_provider_no_traffic(provider, timeframe_minutes, rule)
        
        elif alert_config.type == "traffic_change":
            return await self._evaluate_provider_traffic_change(
                provider, 
                timeframe_minutes,
                alert_config.change_percent or 30,
                alert_config.direction or "both",
                rule
            )
        
        return None
    
    async def _evaluate_provider_no_traffic(
        self,
        provider: Provider,
        timeframe_minutes: int,
        rule: RuleConfig
    ) -> Optional[Alert]:
        """Check if provider has no traffic"""
        query = provider.get_query()
        
        logs = await self.poller.search_logs(
            query,
            from_time=f"now-{timeframe_minutes}m",
            limit=1
        )
        
        if len(logs) > 0:
            logger.debug("provider_has_traffic", provider=provider.service_name)
            return None
        
        # No traffic detected
        severity_str = rule.severity or "warning"
        severity = AlertSeverity.CRITICAL if severity_str == "critical" else AlertSeverity.WARNING
        
        alert = Alert(
            rule_id=f"{provider.service_name}_no_traffic",
            rule_type=RuleType.NO_TRAFFIC.value,
            sa_id=None,
            merchant_name=provider.name,
            severity=severity,
            title=f"🔴 No Traffic - {provider.name}",
            message=(
                f"No logs detected for provider `{provider.name}` ({provider.service_name}) "
                f"in the last {timeframe_minutes} minutes.\n\n"
                f"This may indicate provider integration issues."
            ),
            query=query,
            log_count=0,
            tags=provider.tags + ["provider"]
        )
        
        if self.cache:
            await self.cache.set_cooldown(
                f"{provider.service_name}:no_traffic",
                rule.cooldown_minutes * 60 if rule.cooldown_minutes else 900
            )
        
        logger.warning(
            "provider_no_traffic_alert",
            provider=provider.service_name,
            timeframe_minutes=timeframe_minutes
        )
        
        return alert
    
    async def _evaluate_provider_traffic_change(
        self,
        provider: Provider,
        timeframe_minutes: int,
        change_percent: int,
        direction: str,
        rule: RuleConfig
    ) -> Optional[Alert]:
        """Check for significant traffic change in provider"""
        query = provider.get_query()
        
        # Current window
        current_logs = await self.poller.search_logs(
            query,
            from_time=f"now-{timeframe_minutes}m",
            limit=1000
        )
        current_count = len(current_logs)
        
        # Previous window (same duration, but before current)
        previous_logs = await self.poller.search_logs(
            query,
            from_time=f"now-{timeframe_minutes * 2}m",
            to_time=f"now-{timeframe_minutes}m",
            limit=1000
        )
        previous_count = len(previous_logs)
        
        # Calculate change
        if previous_count == 0:
            if current_count == 0:
                return None
            else:
                change = 100  # From 0 to something
        else:
            change = ((current_count - previous_count) / previous_count) * 100
        
        # Check thresholds based on direction
        should_alert = False
        change_type = ""
        
        if direction in ("both", "drop") and change < -change_percent:
            should_alert = True
            change_type = "drop"
        elif direction in ("both", "spike") and change > change_percent:
            should_alert = True
            change_type = "spike"
        
        if not should_alert:
            logger.debug(
                "provider_traffic_normal",
                provider=provider.service_name,
                change=f"{change:.1f}%",
                threshold=change_percent
            )
            return None
        
        # Traffic change detected
        severity_str = rule.severity or "warning"
        severity = AlertSeverity.CRITICAL if severity_str == "critical" else AlertSeverity.WARNING
        
        emoji = "📉" if change_type == "drop" else "📈"
        
        alert = Alert(
            rule_id=f"{provider.service_name}_traffic_change",
            rule_type="traffic_change",
            sa_id=None,
            merchant_name=provider.name,
            severity=severity,
            title=f"{emoji} Traffic {change_type.title()} - {provider.name}",
            message=(
                f"Significant traffic {change_type} detected for `{provider.name}`.\n\n"
                f"**Current:** {current_count} logs ({timeframe_minutes}m)\n"
                f"**Previous:** {previous_count} logs ({timeframe_minutes}m)\n"
                f"**Change:** {change:+.1f}% (threshold: ±{change_percent}%)"
            ),
            query=query,
            log_count=current_count,
            tags=provider.tags + ["provider", f"traffic_{change_type}"]
        )
        
        if self.cache:
            await self.cache.set_cooldown(
                f"{provider.service_name}:traffic_change",
                rule.cooldown_minutes * 60 if rule.cooldown_minutes else 900
            )
        
        logger.warning(
            "provider_traffic_change_alert",
            provider=provider.service_name,
            change=f"{change:+.1f}%",
            current=current_count,
            previous=previous_count
        )
        
        return alert
    
    def _parse_timeframe(self, timeframe: str) -> int:
        """Parse timeframe string to minutes"""
        try:
            unit = timeframe[-1].lower()
            value = int(timeframe[:-1])
            
            if unit == 'm':
                return value
            if unit == 'h':
                return value * 60
            
            return value
        except (ValueError, IndexError):
            return 15  # default
    
    def _get_severity(self, rule: RuleConfig, merchant: Optional[Merchant]) -> AlertSeverity:
        """Determine alert severity"""
        # Merchant priority overrides
        if merchant and merchant.priority.value == "critical":
            return AlertSeverity.CRITICAL
        
        # Rule severity
        severity_str = rule.severity.lower() if rule.severity else "warning"
        
        severity_map = {
            "critical": AlertSeverity.CRITICAL,
            "warning": AlertSeverity.WARNING,
            "info": AlertSeverity.INFO
        }
        
        return severity_map.get(severity_str, AlertSeverity.WARNING)
