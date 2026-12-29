"""Capa de inteligencia LLM (Fase 10).

Módulos:
- ``events``: detección determinista de eventos sobre Gold/Reconciliation.
- ``context_builder``: construcción de contexto trazable por briefing.
- ``llm_client``: clientes Gemini/GLM con caché, retries y circuit breaker.
- ``validator``: validación JSON Schema + grounding + seguridad.
- ``fallback``: generador determinista sin LLM.
- ``service``: orquestación y persistencia idempotente de briefings.

Atribución obligatoria cuando se usan datos GFW:
"Data provided by Global Fishing Watch" / "Datos proporcionados por Global Fishing Watch".
"""
from __future__ import annotations

__all__ = ["__version__"]
__version__ = "0.1.0"
