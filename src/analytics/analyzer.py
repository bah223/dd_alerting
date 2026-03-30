"""
Log Analyzer

AI-powered analysis of stored logs.
"""

from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any
import structlog

from .ai_client import AIClient, AIProvider
from .log_store import LogStore

logger = structlog.get_logger(__name__)


# System prompts for different analysis types
SYSTEM_PROMPTS = {
    "summary": """Ты - эксперт по анализу логов платёжных систем.
Твоя задача - кратко и понятно описать ситуацию на основе логов.

Правила:
- Отвечай на русском языке
- Будь кратким (3-5 предложений)
- Выделяй критические проблемы
- Не повторяй сырые данные, делай выводы
- Если ошибок нет - так и скажи""",

    "anomaly": """Ты - эксперт по детекции аномалий в логах платёжных систем.
Ищи необычные паттерны, резкие изменения, подозрительную активность.

Правила:
- Отвечай на русском языке
- Фокусируйся на аномалиях, а не на нормальном поведении
- Оценивай серьёзность (критично/важно/информационно)
- Предлагай возможные причины""",

    "troubleshoot": """Ты - эксперт по диагностике проблем платёжных систем.
На основе логов определи причину проблемы и предложи решение.

Правила:
- Отвечай на русском языке
- Структурируй ответ: Проблема -> Причина -> Решение
- Будь конкретным и практичным
- Если данных недостаточно - скажи что нужно""",

    "pattern": """Ты - аналитик паттернов в логах.
Найди повторяющиеся паттерны, закономерности, тренды.

Правила:
- Отвечай на русском языке  
- Группируй похожие события
- Указывай частоту и временные рамки
- Выделяй важные корреляции"""
}


class LogAnalyzer:
    """
    AI-powered log analysis.
    
    Features:
    - Summary generation
    - Anomaly detection
    - Pattern recognition
    - Troubleshooting assistance
    """
    
    def __init__(
        self,
        ai_client: AIClient,
        log_store: LogStore
    ):
        self.ai = ai_client
        self.store = log_store
    
    async def analyze_logs(
        self,
        analysis_type: str = "summary",
        sa_id: Optional[str] = None,
        service: Optional[str] = None,
        hours: int = 1,
        use_cache: bool = True,
        max_logs: int = 100
    ) -> Dict[str, Any]:
        """
        Analyze stored logs with AI.
        
        Args:
            analysis_type: Type of analysis (summary, anomaly, troubleshoot, pattern)
            sa_id: Filter by merchant SA ID
            service: Filter by service name
            hours: Hours to look back
            use_cache: Use cached results if available
            max_logs: Max logs to include in analysis
        
        Returns:
            Analysis result dict
        """
        # Build cache key
        cache_params = {
            "type": analysis_type,
            "sa_id": sa_id,
            "service": service,
            "hours": hours
        }
        
        # Check cache
        if use_cache:
            cached = await self.store.get_cached_analysis(analysis_type, cache_params)
            if cached:
                logger.info("analysis_cache_hit", type=analysis_type)
                return {
                    "type": analysis_type,
                    "result": cached,
                    "cached": True,
                    "params": cache_params
                }
        
        # Get logs
        logs = await self.store.get_logs(
            sa_id=sa_id,
            service=service,
            hours=hours,
            limit=max_logs
        )
        
        if not logs:
            return {
                "type": analysis_type,
                "result": "Нет логов для анализа за указанный период.",
                "cached": False,
                "params": cache_params,
                "log_count": 0
            }
        
        # Prepare logs for prompt
        logs_text = self._format_logs_for_prompt(logs, max_chars=8000)
        
        # Get system prompt
        system_prompt = SYSTEM_PROMPTS.get(analysis_type, SYSTEM_PROMPTS["summary"])
        
        # Build user prompt
        context_parts = []
        if sa_id:
            context_parts.append(f"Мерчант: {sa_id}")
        if service:
            context_parts.append(f"Сервис: {service}")
        context_parts.append(f"Период: последние {hours} ч.")
        context_parts.append(f"Логов: {len(logs)}")
        
        user_prompt = f"""Контекст: {', '.join(context_parts)}

Логи:
{logs_text}

Проанализируй эти логи."""
        
        # Call AI
        result = await self.ai.analyze(
            prompt=user_prompt,
            system_prompt=system_prompt,
            max_tokens=1024,
            temperature=0.3
        )
        
        if not result:
            return {
                "type": analysis_type,
                "result": "Ошибка: AI-анализ недоступен. Проверьте LM Studio или OpenRouter.",
                "cached": False,
                "params": cache_params,
                "log_count": len(logs),
                "error": True
            }
        
        # Cache result
        await self.store.cache_analysis(
            query_type=analysis_type,
            query_params=cache_params,
            result=result,
            provider="ai",
            ttl_minutes=15
        )
        
        return {
            "type": analysis_type,
            "result": result,
            "cached": False,
            "params": cache_params,
            "log_count": len(logs)
        }
    
    def _format_logs_for_prompt(
        self,
        logs: List[Dict[str, Any]],
        max_chars: int = 8000
    ) -> str:
        """Format logs for AI prompt, respecting char limit"""
        lines = []
        total_chars = 0
        
        for log in logs:
            # Format: [timestamp] [status] service: message
            timestamp = log.get("timestamp", "?")[:19]  # Just datetime part
            status = log.get("status", "?")
            service = log.get("service", "?")
            message = log.get("message", "")[:500]  # Limit message length
            
            line = f"[{timestamp}] [{status}] {service}: {message}"
            
            if total_chars + len(line) > max_chars:
                lines.append(f"... и ещё {len(logs) - len(lines)} логов")
                break
            
            lines.append(line)
            total_chars += len(line) + 1
        
        return "\n".join(lines)
    
    async def quick_summary(
        self,
        hours: int = 1
    ) -> str:
        """Get quick summary of recent logs"""
        result = await self.analyze_logs(
            analysis_type="summary",
            hours=hours,
            max_logs=50
        )
        return result.get("result", "Ошибка анализа")
    
    async def check_for_anomalies(
        self,
        sa_id: Optional[str] = None,
        service: Optional[str] = None,
        hours: int = 6
    ) -> str:
        """Check for anomalies in logs"""
        result = await self.analyze_logs(
            analysis_type="anomaly",
            sa_id=sa_id,
            service=service,
            hours=hours,
            max_logs=200
        )
        return result.get("result", "Ошибка анализа")
    
    async def troubleshoot(
        self,
        description: str,
        sa_id: Optional[str] = None,
        service: Optional[str] = None,
        hours: int = 2
    ) -> str:
        """
        AI-assisted troubleshooting.
        
        Args:
            description: Problem description from user
            sa_id: Optional merchant filter
            service: Optional service filter
            hours: Hours to look back
        
        Returns:
            AI troubleshooting response
        """
        # Get relevant logs
        logs = await self.store.get_logs(
            sa_id=sa_id,
            service=service,
            status="error",  # Focus on errors
            hours=hours,
            limit=100
        )
        
        logs_text = self._format_logs_for_prompt(logs, max_chars=6000)
        
        system_prompt = SYSTEM_PROMPTS["troubleshoot"]
        
        user_prompt = f"""Пользователь сообщает о проблеме:
"{description}"

Контекст:
- SA ID: {sa_id or 'не указан'}
- Сервис: {service or 'не указан'}
- Период: последние {hours} ч.

Логи ошибок ({len(logs)} шт.):
{logs_text}

Помоги диагностировать и решить проблему."""
        
        result = await self.ai.analyze(
            prompt=user_prompt,
            system_prompt=system_prompt,
            max_tokens=1500,
            temperature=0.3
        )
        
        return result or "Ошибка: AI-анализ недоступен"
    
    async def get_status(self) -> Dict[str, Any]:
        """Get analyzer status"""
        # Check AI availability
        lm_studio_ok = await self.ai.check_lm_studio()
        
        # Get log stats
        stats = await self.store.get_log_summary(hours=24)
        
        return {
            "ai": self.ai.get_status(),
            "lm_studio_available": lm_studio_ok,
            "logs_stored_24h": stats.get("total", 0),
            "logs_by_status": stats.get("by_status", {}),
            "ready": lm_studio_ok or bool(self.ai.openrouter.api_key)
        }
