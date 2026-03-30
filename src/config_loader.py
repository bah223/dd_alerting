"""
Configuration Loader

Loads YAML configuration files for rules, merchants, and providers.
"""

import os
from pathlib import Path
from typing import List, Optional
from dataclasses import dataclass
import yaml
import structlog

from .models import (
    RuleConfig, RuleType, 
    Merchant, MerchantPriority, MerchantAlertConfig,
    Provider, ProviderPriority, ProviderAlertConfig
)

logger = structlog.get_logger(__name__)


@dataclass
class LoadedConfig:
    """Container for loaded configuration"""
    rules: List[RuleConfig]
    merchants: List[Merchant]
    providers: List[Provider]


def load_yaml_file(path: Path) -> dict:
    """Load a YAML file"""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_rules_from_dict(data: dict) -> List[RuleConfig]:
    """Parse rules from dictionary"""
    rules = []
    
    for rule_data in data.get("rules", []):
        try:
            rule = RuleConfig(
                id=rule_data.get("id"),
                name=rule_data["name"],
                type=RuleType(rule_data["type"]),
                enabled=rule_data.get("enabled", True),
                sa_id=rule_data.get("sa_id"),
                service=rule_data.get("service"),
                query=rule_data.get("query"),
                query_template=rule_data.get("query_template"),
                threshold=rule_data.get("threshold"),
                threshold_warning=rule_data.get("threshold_warning"),
                timeframe=rule_data.get("timeframe", "15m"),
                error_patterns=rule_data.get("error_patterns"),
                notify=rule_data.get("notify", []),
                notify_on_resolve=rule_data.get("notify_on_resolve", True),
                cooldown_minutes=rule_data.get("cooldown_minutes", 15),
                max_alerts_per_hour=rule_data.get("max_alerts_per_hour", 4),
                tags=rule_data.get("tags", []),
                description=rule_data.get("description"),
                severity=rule_data.get("severity", "warning")
            )
            rules.append(rule)
            
        except Exception as e:
            logger.error("rule_parse_error", rule=rule_data.get("name"), error=str(e))
    
    return rules


def load_merchants_from_dict(data: dict) -> List[Merchant]:
    """Parse merchants from dictionary"""
    merchants = []
    
    for merchant_data in data.get("merchants", []):
        try:
            # Parse alert configs
            alerts = []
            for alert_data in merchant_data.get("alerts", []):
                alert_config = MerchantAlertConfig(
                    type=alert_data["type"],
                    enabled=alert_data.get("enabled", True),
                    timeframe=alert_data.get("timeframe"),
                    day_timeframe=alert_data.get("day_timeframe"),
                    night_timeframe=alert_data.get("night_timeframe"),
                    change_percent=alert_data.get("change_percent", 30),
                    direction=alert_data.get("direction", "drop"),
                    compare_window=alert_data.get("compare_window", "1h"),
                    active_hours_start=alert_data.get("active_hours_start", 10),
                    active_hours_end=alert_data.get("active_hours_end", 22),
                    threshold=alert_data.get("threshold"),
                    notify=alert_data.get("notify"),
                    severity=alert_data.get("severity"),
                    custom_query=alert_data.get("custom_query"),
                    error_patterns=alert_data.get("error_patterns")
                )
                alerts.append(alert_config)
            
            # Parse priority
            priority_str = merchant_data.get("priority", "normal").lower()
            try:
                priority = MerchantPriority(priority_str)
            except ValueError:
                priority = MerchantPriority.NORMAL
            
            merchant = Merchant(
                sa_id=merchant_data.get("sa_id"),
                service_name=merchant_data.get("service_name"),
                name=merchant_data["name"],
                priority=priority,
                group=merchant_data.get("group"),
                enabled=merchant_data.get("enabled", True),
                alerts=alerts,
                notify_default=merchant_data.get("notify_default", []),
                tags=merchant_data.get("tags", []),
                metadata=merchant_data.get("metadata", {}),
                contact_email=merchant_data.get("contact_email"),
                contact_slack=merchant_data.get("contact_slack")
            )
            merchants.append(merchant)
            
        except Exception as e:
            logger.error("merchant_parse_error", merchant=merchant_data.get("name"), error=str(e))
    
    return merchants


def load_providers_from_dict(data: dict) -> List[Provider]:
    """Parse providers from dictionary"""
    providers = []
    
    for provider_data in data.get("providers", []):
        try:
            # Parse alert configs
            alerts = []
            for alert_data in provider_data.get("alerts", []):
                alert_config = ProviderAlertConfig(
                    type=alert_data["type"],
                    enabled=alert_data.get("enabled", True),
                    timeframe=alert_data.get("timeframe"),
                    change_percent=alert_data.get("change_percent"),
                    direction=alert_data.get("direction"),
                    compare_window=alert_data.get("compare_window"),
                    notify=alert_data.get("notify"),
                    severity=alert_data.get("severity")
                )
                alerts.append(alert_config)
            
            # Parse priority
            priority_str = provider_data.get("priority", "normal").lower()
            try:
                priority = ProviderPriority(priority_str)
            except ValueError:
                priority = ProviderPriority.NORMAL
            
            provider = Provider(
                service_name=provider_data["service_name"],
                name=provider_data["name"],
                priority=priority,
                enabled=provider_data.get("enabled", True),
                alerts=alerts,
                tags=provider_data.get("tags", []),
                metadata=provider_data.get("metadata", {})
            )
            providers.append(provider)
            
        except Exception as e:
            logger.error("provider_parse_error", provider=provider_data.get("name"), error=str(e))
    
    return providers


def load_config(config_dir: str = "rules_config") -> LoadedConfig:
    """
    Load all configuration from directory.
    
    Expected structure:
        rules_config/
            rules.yaml          # Global rules
            merchants.yaml      # Merchant configurations
            *.yaml              # Additional rule/merchant files
    
    Args:
        config_dir: Path to configuration directory
    
    Returns:
        LoadedConfig with rules and merchants
    """
    config_path = Path(config_dir)
    
    if not config_path.exists():
        logger.warning("config_dir_not_found", path=config_dir)
        return LoadedConfig(rules=[], merchants=[], providers=[])
    
    all_rules = []
    all_merchants = []
    all_providers = []
    
    # Load all YAML files
    for yaml_file in config_path.glob("*.yaml"):
        try:
            data = load_yaml_file(yaml_file)
            
            # Check for rules
            if "rules" in data:
                rules = load_rules_from_dict(data)
                all_rules.extend(rules)
                logger.info("rules_loaded_from_file", file=yaml_file.name, count=len(rules))
            
            # Check for merchants
            if "merchants" in data:
                merchants = load_merchants_from_dict(data)
                all_merchants.extend(merchants)
                logger.info("merchants_loaded_from_file", file=yaml_file.name, count=len(merchants))
            
            # Check for providers
            if "providers" in data:
                providers = load_providers_from_dict(data)
                all_providers.extend(providers)
                logger.info("providers_loaded_from_file", file=yaml_file.name, count=len(providers))
                
        except Exception as e:
            logger.error("config_file_error", file=yaml_file.name, error=str(e))
    
    # Also try .yml extension
    for yaml_file in config_path.glob("*.yml"):
        try:
            data = load_yaml_file(yaml_file)
            
            if "rules" in data:
                rules = load_rules_from_dict(data)
                all_rules.extend(rules)
            
            if "merchants" in data:
                merchants = load_merchants_from_dict(data)
                all_merchants.extend(merchants)
            
            if "providers" in data:
                providers = load_providers_from_dict(data)
                all_providers.extend(providers)
                
        except Exception as e:
            logger.error("config_file_error", file=yaml_file.name, error=str(e))
    
    logger.info(
        "config_loaded",
        total_rules=len(all_rules),
        total_merchants=len(all_merchants),
        total_providers=len(all_providers)
    )
    
    return LoadedConfig(rules=all_rules, merchants=all_merchants, providers=all_providers)


def save_merchants(merchants: List[Merchant], path: str = "rules_config/merchants.yaml") -> None:
    """Save merchants to YAML file"""
    data = {
        "merchants": [
            {
                "sa_id": m.sa_id,
                "name": m.name,
                "priority": m.priority.value,
                "group": m.group,
                "enabled": m.enabled,
                "alerts": [
                    {
                        "type": a.type,
                        "enabled": a.enabled,
                        "timeframe": a.timeframe,
                        "threshold": a.threshold,
                        "notify": a.notify,
                        "severity": a.severity
                    }
                    for a in m.alerts
                ],
                "notify_default": m.notify_default,
                "tags": m.tags,
                "contact_email": m.contact_email,
                "contact_slack": m.contact_slack
            }
            for m in merchants
        ]
    }
    
    with open(path, "w", encoding="utf-8") as f:
        yaml.dump(data, f, default_flow_style=False, allow_unicode=True, sort_keys=False)
    
    logger.info("merchants_saved", path=path, count=len(merchants))
