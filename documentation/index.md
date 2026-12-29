# 📚 Portal de Documentación: Data Intelligence Platform

Bienvenido a la base de conocimiento técnico de la **Data Intelligence Platform**. 

Esta carpeta contiene la documentación modular del proyecto. En lugar de un único archivo monolítico, el conocimiento se ha dividido en manuales independientes para garantizar una lectura ágil, evitar la sobrecarga cognitiva y facilitar el mantenimiento a largo plazo.

## 🧭 Índice de Documentos

A continuación, se presenta el mapa completo de la documentación. Haz clic en cualquier enlace para profundizar en el tema:

| Documento | Propósito Principal | Audiencia Objetivo |
| :--- | :--- | :--- |
| 🎯 **[01. Visión y Principios](./01_vision_purpose.md)** | Los fundamentos de ingeniería, el caso de uso (AIS) y los pilares del proyecto. | Todos (Es el punto de partida). |
| 🏛️ **[02. Arquitectura de Referencia](./02_architecture.md)** | El flujo Medallion, el stack tecnológico completo (hasta la Fase 12) y los Quality Gates. | Arquitectos de Datos, Tech Leads. |
| 📊 **[03. Estado y Fases](./03_status_phases.md)** | Radiografía técnica de las 10 fases completadas con sus métricas exactas. | Data Engineers, QA, Reclutadores. |
| 🔒 **[04. Seguridad y RBAC](./04_security_roadmap.md)** | Postura de seguridad, aislamiento de red, JWT y el modelo de *Least Privilege*. | Security Engineers, DevOps. |
| 🎯 **[05. Calidad y Gobernanza](./05_quality_governance.md)** | Contratos de datos, linaje inmutable y el sistema de cuarentena (No-Silent Drops). | Data Stewards, Analistas, Auditores. |
| 🚀 **[06. Guía de Inicio Rápido](./06_quickstart_guide.md)** | El paso a paso en terminal para levantar toda la plataforma en Fedora Linux. | Desarrolladores, Contribuyentes. |
| 🗺️ **[Hoja de Ruta](./07_roadmap.md)** | El futuro del proyecto: CI/CD, AWS, Terraform y Snowflake. | Product Managers, Stakeholders. |
| 🌐 **[08. Integración GFW](./08_gfw_integration.md)** | Fuente complementaria, rate limit, deduplicación, mapeo de puertos y reconciliación (`both_agree = 2.476`). | Data Engineers, Analistas, Auditores. |
| 🛡️ **[09. Hardening Fase 9](./09_phase9_hardening.md)** | Particiones, Shadow Partition, incrementales sin full refresh, RLS y validación con datos reales. | Data Engineers, SRE, Tech Leads. |
| 🧠 **[10. Capa de Inteligencia](./10_intelligence_layer.md)** | Briefings LLM validados (B+C), fallback determinista, caché, DAG 08, API y visor Streamlit. | Data Engineers, QA, Analistas, Auditores. |

---

## 💡 ¿Por dónde empezar?

*   **Si eres nuevo en el proyecto:** Lee el documento **01** para entender el propósito, y luego el **06** para levantar el entorno local y verlo funcionar.
*   **Si quieres entender el código y la infraestructura:** Ve directamente al **02** (Arquitectura) y al **03** (Estado de las fases).
*   **Si eres auditor o científico de datos:** El **05** (Calidad y Gobernanza) y el **04** (Seguridad) contienen las garantías técnicas del pipeline.

---

## 🛠️ Filosofía de la Documentación

Toda decisión técnica relevante en este proyecto está registrada bajo el siguiente esquema metodológico:

> **Problema → Alternativas → Decisión → Justificación → Consecuencias → Mejoras Futuras**

Esto asegura que el repositorio no sea solo una colección de código, sino un registro auditable del proceso de ingeniería.
