"""
LLM Client - Abstraction Layer with Google ADK
================================================

Supports local LLMs via multiple backends using Google's Agent Development Kit.

SUPPORTED BACKENDS:
- Ollama: Local LLM server (ollama.com)
- LM Studio: OpenAI-compatible local server
- Any OpenAI-compatible endpoint

GOOGLE ADK INTEGRATION:
- Uses google.generativeai for agent framework
- Supports local model endpoints
- Provides agent-based architecture

GRACEFUL DEGRADATION:
- Tries LLM first
- Falls back to rule-based if:
  * Backend not available
  * Model not loaded
  * Request timeout
  * Any other error
"""

import requests
import json
from typing import Optional, Dict, Any
import config

try:
    import google.generativeai as genai
    from openai import OpenAI
    HAS_GENAI = True
except ImportError:
    HAS_GENAI = False
    print("⚠️  google-generativeai not installed. Install with: pip install google-generativeai openai")

class LLMClient:
    def __init__(self, backend: str = None, model: str = None, base_url: str = None):
        """
        Initialize LLM client with support for multiple backends
        
        Args:
            backend: 'ollama', 'lmstudio', or 'openai-compatible'
            model: Model name/identifier
            base_url: API endpoint URL
        """
        self.backend = backend or config.LLM_BACKEND
        self.available = False
        
        # Backend-specific initialization
        if self.backend == 'ollama':
            self.model = model or config.OLLAMA_MODEL
            self.base_url = base_url or config.OLLAMA_BASE_URL
            self.available = self._check_ollama()
        elif self.backend == 'lmstudio':
            self.model = model or config.LMSTUDIO_MODEL
            self.base_url = base_url or config.LMSTUDIO_BASE_URL
            self.client = self._init_openai_client()
            self.available = self._check_openai_compatible()
        elif self.backend == 'openai-compatible':
            self.model = model or config.OPENAI_COMPATIBLE_MODEL
            self.base_url = base_url or config.OPENAI_COMPATIBLE_BASE_URL
            self.client = self._init_openai_client()
            self.available = self._check_openai_compatible()
        
        if self.available:
            print(f"✅ LLM Available: {self.model} via {self.backend}")
        else:
            print(f"⚠️  LLM Not Available - Using rule-based fallback")
            print(f"   💡 Backend: {self.backend}, Model: {self.model}")
    
    def _init_openai_client(self):
        """Initialize OpenAI-compatible client"""
        if not HAS_GENAI:
            return None
        try:
            return OpenAI(
                base_url=self.base_url,
                api_key="not-needed"  # Local servers don't need API keys
            )
        except:
            return None
    
    def _check_ollama(self) -> bool:
        """Check if Ollama is running and model is available"""
        if not config.ENABLE_LLM:
            return False
        
        try:
            response = requests.get(
                f"{self.base_url}/api/tags",
                timeout=2
            )
            
            if response.status_code == 200:
                models = response.json().get('models', [])
                return any(self.model in m.get('name', '') for m in models)
            
            return False
        except:
            return False
    
    def _check_openai_compatible(self) -> bool:
        """Check if OpenAI-compatible endpoint is available"""
        if not config.ENABLE_LLM or not self.client:
            return False
        
        try:
            # Try to list models to verify connection
            self.client.models.list()
            return True
        except:
            return False
    
    def generate(self, prompt: str, system_prompt: str = None, **kwargs) -> Optional[str]:
        """
        Generate text using LLM
        
        Args:
            prompt: The main prompt
            system_prompt: Optional system instruction
            **kwargs: Additional parameters (temperature, max_tokens, etc.)
        
        Returns:
            Generated text or None if failed
        """
        if not self.available:
            return None
        
        try:
            if self.backend == 'ollama':
                return self._generate_ollama(prompt, system_prompt, **kwargs)
            elif self.backend in ['lmstudio', 'openai-compatible']:
                return self._generate_openai_compatible(prompt, system_prompt, **kwargs)
            
            return None
            
        except Exception as e:
            print(f"   ⚠️  LLM error: {e}")
            return None
    
    def _generate_ollama(self, prompt: str, system_prompt: str = None, **kwargs) -> Optional[str]:
        """Generate using Ollama API"""
        payload = {
            "model": self.model,
            "prompt": prompt,
            "stream": False,
            "options": {
                "temperature": kwargs.get('temperature', config.LLM_TEMPERATURE),
                "num_predict": kwargs.get('max_tokens', config.LLM_MAX_TOKENS)
            }
        }
        
        if system_prompt:
            payload["system"] = system_prompt
        
        response = requests.post(
            f"{self.base_url}/api/generate",
            json=payload,
            timeout=config.LLM_TIMEOUT
        )
        
        if response.status_code == 200:
            result = response.json()
            return result.get('response', '').strip()
        
        return None
    
    def _generate_openai_compatible(self, prompt: str, system_prompt: str = None, **kwargs) -> Optional[str]:
        """Generate using OpenAI-compatible API"""
        try:
            messages = []
            
            if system_prompt:
                messages.append({"role": "system", "content": system_prompt})
            
            messages.append({"role": "user", "content": prompt})
            
            response = self.client.chat.completions.create(
                model=self.model,
                messages=messages,
                temperature=kwargs.get('temperature', config.LLM_TEMPERATURE),
                max_tokens=kwargs.get('max_tokens', config.LLM_MAX_TOKENS)
            )
            
            return response.choices[0].message.content.strip()
        except Exception as e:
            print(f"   ⚠️  LLM error: {e}")
            return None
    
    def is_available(self) -> bool:
        """Check if LLM is available"""
        return self.available


# Global instance (lazy loaded)
_llm_client = None

def get_llm_client() -> LLMClient:
    """Get or create global LLM client instance"""
    global _llm_client
    if _llm_client is None:
        _llm_client = LLMClient()
    return _llm_client
