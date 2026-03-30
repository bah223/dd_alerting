"""
AI Client

Unified client for LM Studio (local) and OpenRouter (cloud).
Both use OpenAI-compatible API format.
"""

import asyncio
import aiohttp
from enum import Enum
from typing import Optional, List, Dict, Any
from dataclasses import dataclass
import structlog

logger = structlog.get_logger(__name__)


class AIProvider(Enum):
    """Available AI providers"""
    LM_STUDIO = "lm_studio"      # Local - free
    OPENROUTER = "openrouter"    # Cloud - paid/free tiers


@dataclass
class AIConfig:
    """AI provider configuration"""
    provider: AIProvider
    base_url: str
    api_key: Optional[str] = None
    model: str = "local-model"
    max_tokens: int = 2048
    temperature: float = 0.3


# Default configurations
LM_STUDIO_CONFIG = AIConfig(
    provider=AIProvider.LM_STUDIO,
    base_url="http://host.docker.internal:1234/v1",  # Docker -> host LM Studio
    model="local-model",  # LM Studio uses loaded model
    max_tokens=2048,
    temperature=0.3
)

OPENROUTER_CONFIG = AIConfig(
    provider=AIProvider.OPENROUTER,
    base_url="https://openrouter.ai/api/v1",
    model="mistralai/mistral-7b-instruct:free",  # Free tier
    max_tokens=2048,
    temperature=0.3
)


class AIClient:
    """
    Unified AI client with fallback support.
    
    Priority:
    1. LM Studio (local, free, fast)
    2. OpenRouter (cloud, fallback)
    """
    
    def __init__(
        self,
        lm_studio_url: Optional[str] = None,
        openrouter_key: Optional[str] = None,
        openrouter_model: Optional[str] = None,
        prefer_local: bool = True
    ):
        self._session: Optional[aiohttp.ClientSession] = None
        self.prefer_local = prefer_local
        
        # Configure LM Studio
        self.lm_studio = AIConfig(
            provider=AIProvider.LM_STUDIO,
            base_url=lm_studio_url or "http://host.docker.internal:1234/v1",
            model="local-model",
            max_tokens=2048,
            temperature=0.3
        )
        
        # Configure OpenRouter
        self.openrouter = AIConfig(
            provider=AIProvider.OPENROUTER,
            base_url="https://openrouter.ai/api/v1",
            api_key=openrouter_key,
            model=openrouter_model or "mistralai/mistral-7b-instruct:free",
            max_tokens=2048,
            temperature=0.3
        )
        
        self._lm_studio_available: Optional[bool] = None
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create aiohttp session"""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=120)  # LLM can be slow
            )
        return self._session
    
    async def close(self) -> None:
        """Close session"""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def check_lm_studio(self) -> bool:
        """Check if LM Studio is available"""
        try:
            session = await self._get_session()
            async with session.get(
                f"{self.lm_studio.base_url}/models",
                timeout=aiohttp.ClientTimeout(total=5)
            ) as response:
                if response.status == 200:
                    data = await response.json()
                    models = data.get("data", [])
                    if models:
                        # Use the first loaded model
                        self.lm_studio.model = models[0].get("id", "local-model")
                        logger.info("lm_studio_available", model=self.lm_studio.model)
                        self._lm_studio_available = True
                        return True
        except Exception as e:
            logger.debug("lm_studio_not_available", error=str(e))
        
        self._lm_studio_available = False
        return False
    
    async def _call_api(
        self,
        config: AIConfig,
        messages: List[Dict[str, str]],
        **kwargs
    ) -> Optional[str]:
        """Make API call to provider"""
        session = await self._get_session()
        
        headers = {"Content-Type": "application/json"}
        if config.api_key:
            headers["Authorization"] = f"Bearer {config.api_key}"
        
        # OpenRouter specific headers
        if config.provider == AIProvider.OPENROUTER:
            headers["HTTP-Referer"] = "https://github.com/dd-alerting"
            headers["X-Title"] = "DD Alerting"
        
        payload = {
            "model": config.model,
            "messages": messages,
            "max_tokens": kwargs.get("max_tokens", config.max_tokens),
            "temperature": kwargs.get("temperature", config.temperature),
            "stream": False
        }
        
        try:
            async with session.post(
                f"{config.base_url}/chat/completions",
                json=payload,
                headers=headers
            ) as response:
                if response.status != 200:
                    error_text = await response.text()
                    logger.error(
                        "ai_api_error",
                        provider=config.provider.value,
                        status=response.status,
                        error=error_text[:200]
                    )
                    return None
                
                data = await response.json()
                content = data["choices"][0]["message"]["content"]
                
                logger.info(
                    "ai_response_received",
                    provider=config.provider.value,
                    model=config.model,
                    tokens=data.get("usage", {}).get("total_tokens", "?")
                )
                
                return content
                
        except asyncio.TimeoutError:
            logger.error("ai_timeout", provider=config.provider.value)
            return None
        except Exception as e:
            logger.error("ai_error", provider=config.provider.value, error=str(e))
            return None
    
    async def chat(
        self,
        messages: List[Dict[str, str]],
        prefer_provider: Optional[AIProvider] = None,
        fallback: bool = True,
        **kwargs
    ) -> Optional[str]:
        """
        Send chat completion request.
        
        Args:
            messages: List of message dicts with 'role' and 'content'
            prefer_provider: Force specific provider
            fallback: Allow fallback to other provider
            **kwargs: Additional params (max_tokens, temperature)
        
        Returns:
            AI response text or None
        """
        providers_to_try = []
        
        if prefer_provider:
            if prefer_provider == AIProvider.LM_STUDIO:
                providers_to_try.append(self.lm_studio)
            else:
                providers_to_try.append(self.openrouter)
        elif self.prefer_local:
            providers_to_try.append(self.lm_studio)
            if fallback and self.openrouter.api_key:
                providers_to_try.append(self.openrouter)
        else:
            if self.openrouter.api_key:
                providers_to_try.append(self.openrouter)
            if fallback:
                providers_to_try.append(self.lm_studio)
        
        for config in providers_to_try:
            # Check LM Studio availability on first use
            if config.provider == AIProvider.LM_STUDIO:
                if self._lm_studio_available is None:
                    await self.check_lm_studio()
                if not self._lm_studio_available:
                    continue
            
            # Skip OpenRouter if no API key
            if config.provider == AIProvider.OPENROUTER and not config.api_key:
                continue
            
            result = await self._call_api(config, messages, **kwargs)
            if result:
                return result
        
        logger.error("ai_all_providers_failed")
        return None
    
    async def analyze(
        self,
        prompt: str,
        system_prompt: Optional[str] = None,
        **kwargs
    ) -> Optional[str]:
        """
        Simple analyze helper.
        
        Args:
            prompt: User prompt
            system_prompt: Optional system context
            **kwargs: Additional params
        
        Returns:
            AI response
        """
        messages = []
        
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        
        messages.append({"role": "user", "content": prompt})
        
        return await self.chat(messages, **kwargs)
    
    def get_status(self) -> Dict[str, Any]:
        """Get provider status"""
        return {
            "lm_studio": {
                "available": self._lm_studio_available,
                "url": self.lm_studio.base_url,
                "model": self.lm_studio.model
            },
            "openrouter": {
                "configured": bool(self.openrouter.api_key),
                "model": self.openrouter.model
            },
            "prefer_local": self.prefer_local
        }
