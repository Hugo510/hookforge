# hookforge

Backend modular para recibir eventos y entregarlos de forma asíncrona mediante webhooks.

## Estado

API HTTP multitenant, persistencia PostgreSQL, idempotencia, outbox transaccional, entrega HTTPS firmada, reintentos, dead-letter queue y métricas.

## Ejecutar

Requisitos: Go 1.27.5 o posterior.

```powershell
go run ./cmd/hookforge
```

Endpoints iniciales:

```powershell
curl.exe http://localhost:8080/healthz
curl.exe http://localhost:8080/readyz

curl.exe -X POST http://localhost:8080/v1/events `
  -H "Content-Type: application/json" `
  -d '{"type":"invoice.created","data":{"amount":100}}'
```

Configuración:

- `PORT`: puerto HTTP; default `8080`.
- `APP_ENV`: entorno; default `development`.
- `SHUTDOWN_TIMEOUT`: tiempo máximo de apagado; default `10s`.
- `DATABASE_URL`: conexión PostgreSQL opcional. Si no existe, se usa memoria.
- `HOOKFORGE_API_KEY`: API key opcional para proteger `/v1/events`.
- `HOOKFORGE_TENANT_ID`: tenant asociado a esa API key; default `local`.
- `HOOKFORGE_WORKERS`: número de workers concurrentes (1–16, default 2).
- `HOOKFORGE_RATE_LIMIT`: solicitudes HTTP autorizadas por tenant y minuto (default 120). El contador es local al proceso.
- `HOOKFORGE_USERS_JSON`: lista JSON opcional de usuarios de servicio con `name`, `api_key`, `tenant_id` y `role` (`admin`, `producer` o `reader`). Reemplaza la autenticación de clave única cuando está configurada.

Cuando `HOOKFORGE_API_KEY` está configurada, agrega `-H "X-API-Key: ..."` a las rutas protegidas `/v1/*` y `/metrics`. Puedes enviar `Idempotency-Key` para que un reintento seguro devuelva el mismo evento en lugar de crear un duplicado.

Puedes registrar destinos webhook por tenant:

```powershell
curl.exe -X POST http://localhost:8080/v1/destinations `
  -H "Content-Type: application/json" `
  -d '{"name":"Billing","url":"https://example.com/hooks","event_types":["invoice.created"]}'

curl.exe http://localhost:8080/v1/destinations
```

Cada evento nuevo crea entregas `pending` en el outbox para los destinos habilitados del tenant. El worker puede activarse configurando `HOOKFORGE_SIGNING_SECRET` (secreto aleatorio de al menos 32 bytes) y autenticación por API key. Los destinos deben usar HTTPS en el puerto 443.

Las suscripciones usan coincidencia exacta por tipo de evento. Una lista vacía u omitida suscribe a todos los tipos.

`GET /v1/deliveries` consulta las entregas del tenant y `GET /metrics` expone sus conteos por estado en formato Prometheus. El worker realiza hasta cinco intentos con backoff exponencial, reserva temporal de un minuto y estado terminal `dead` (dead-letter queue) al agotarlos. Una respuesta 2xx marca la entrega como `delivered`.

La entrega tiene semántica al menos una vez, por lo que el receptor debe deduplicar mediante el encabezado `Idempotency-Key` estable. Cada destino tiene una clave derivada como HMAC-SHA256(secreto maestro, ID del destino), en bytes. El operador comparte únicamente esa clave derivada con el receptor por un canal seguro.

Consulta entregas con `GET /v1/deliveries?status=dead&limit=25&offset=0`. También se admite `event_id`; el límite predeterminado es 50 y el máximo 100. Un administrador puede ejecutar `POST /v1/deliveries/{id}/replay` para reactivar una entrega muerta. Conserva su identificador de idempotencia y vuelve a tener cinco intentos.

El circuit breaker local al proceso se abre por destino tras tres fallos, espera 30 segundos y permite una sola prueba de recuperación. Las entregas pospuestas por el circuito abierto conservan sus intentos.

El receptor verifica `X-Hookforge-Signature` (prefijo `sha256=` seguido de hexadecimal) calculando HMAC-SHA256 con su clave derivada sobre `timestamp + "." + deliveryID + "." + cuerpo HTTP exacto`. Comprueba también `X-Hookforge-Timestamp` con una ventana temporal breve y compara firmas en tiempo constante.

Los envíos usan TLS, un timeout de diez segundos, resolución DNS seguida de conexión directa a una IP pública validada, sin proxies ni redirecciones. Los destinos privados y rangos especiales se bloquean. En producción se recomienda combinar esto con una política de salida de red.

Los roles permiten administrar todos los endpoints protegidos (`admin`), publicar eventos (`producer`) o consultar recursos y métricas (`reader`).

## Desarrollo

```powershell
gofmt -w cmd internal
go test ./...
go vet ./...
go test -race ./...
go test -run '^$' -bench BenchmarkMemoryOutbox -benchmem ./internal/events
```

## PostgreSQL local

Docker Compose levanta PostgreSQL en `localhost:54329`:

```powershell
docker compose up -d --wait postgres
$env:DATABASE_URL = "postgres://hookforge:hookforge@localhost:54329/hookforge?sslmode=disable"
go test -tags=integration ./internal/events
go run ./cmd/hookforge
docker compose down
```

Los tests de integración verifican conexión, migraciones idempotentes, persistencia de eventos y el ciclo de entrega con reservas e idempotencia. `docker compose down` conserva el volumen local; usa `docker compose down -v` solo si quieres borrar los datos de desarrollo.

## Arquitectura inicial

```text
cmd/hookforge/       composición del proceso y graceful shutdown
internal/config/     configuración por variables de entorno
internal/api/        HTTP handlers, errores y middleware de logging
internal/events/     dominio de eventos y contrato de persistencia
```

El almacenamiento en memoria es el fallback local. Con `DATABASE_URL`, hookforge conecta a PostgreSQL y ejecuta las migraciones embebidas antes de iniciar el servidor.

## Contenedor

```powershell
docker build -t hookforge:1.0.0 .
docker run --rm -p 8080:8080 hookforge:1.0.0
```

La imagen utiliza compilación multistage, certificados CA y un usuario sin privilegios. Consulta [la arquitectura](docs/architecture.md) para ver los límites y el flujo completo.

## Roadmap

- [x] API HTTP base y health checks
- [x] Crear y consultar eventos
- [x] Contrato de persistencia intercambiable
- [x] Persistencia PostgreSQL y migraciones
- [x] Contexto de tenant y autenticación por API key
- [x] Idempotency keys para reintentos seguros
- [x] Destinos webhook y outbox transaccional
- [x] Usuarios de servicio configurados y RBAC
- [x] Reserva y recuperación de entregas en el outbox
- [x] Consulta de entregas y métricas por tenant
- [x] Workers de entrega y reintentos
- [x] Dead-letter queue
- [x] Firmas HMAC
- [x] Métricas y [OpenAPI](openapi.yaml)
- [x] Replay, suscripciones, rate limiting, worker pool y circuit breaker
- [x] Paginación de entregas, benchmark y contenedor

## Licencia

MIT. Consulta [LICENSE](LICENSE).
