# Visor de Inteligencia Marítima

Interfaz Streamlit de solo lectura para los briefings y eventos de la capa de
inteligencia. **No conecta a PostgreSQL**: consume la API REST por HTTP mediante
peticiones `GET` con timeout de 8 segundos.

## Ejecución

Desde la raíz del repositorio:

```bash
streamlit run dashboards/intelligence_viewer.py
```

La aplicación abre en `http://localhost:8501`.

## Configuración

| Variable | Default | Descripción |
| :--- | :--- | :--- |
| `INTELLIGENCE_API_URL` | `http://localhost:8000` | URL base de la API. Incluye el prefijo si la API sirve los endpoints bajo `/api/v1`. |

Ejemplo:

```bash
INTELLIGENCE_API_URL=http://localhost:8000/api/v1 \
  streamlit run dashboards/intelligence_viewer.py
```

## Endpoints consumidos

- `GET {BASE}/briefings?briefing_type=&status=&limit=&offset=`
- `GET {BASE}/intelligence/events?event_type=&severity=&limit=&offset=`

La UI no realiza `POST`, `PUT` ni `DELETE`. Si la API no responde o devuelve un
código distinto de 200, se muestra un mensaje de error legible (sin trazas).

## Atribución

Cuando un briefing o evento incluye `attribution`, se muestra de forma destacada;
además, el encabezado y la barra lateral muestran siempre
*Data provided by Global Fishing Watch*.
