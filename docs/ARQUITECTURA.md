# Arquitectura y flujos

## Flujo 1 – Crear pedido
1. `POST /api/orders` → API Gateway valida JWT → `order-service` valida JWT de nuevo.
2. `order-service` consulta cada producto a `catalog-service` (`GET /api/catalog/products/{id}`, reenviando el JWT).
3. Guarda el pedido (`CREADO`) y publica un `OrderEvent` interno en el commit.
4. Post-commit: `KafkaOrderPublisher` envía `PedidoCreado` a `pedidos360.pedidos.eventos` (clave = `orderId`).
5. La respuesta HTTP **no espera** a ningún consumidor. Los consumer groups reaccionan solos:
   `order-notificaciones` (aviso al cliente), `order-auditoria` (bitácora), `catalog-demand-analytics` y `catalog-demand-streams` (demanda).

## Flujo 2 – Aceptar pedido (`PUT /api/orders/{id}/status` = ACEPTADO)
1. Valida la transición con `OrderStateMachine`.
2. **Sincrónico**: `POST /api/catalog/stock/reserve` (atómico; 409 si no hay stock). Con bloqueo pesimista por fila.
3. Guarda el estado; si falla, compensa con `/stock/release`.
4. Post-commit: `PedidoEstadoCambiado` (estado ACEPTADO) al mismo tópico. El grupo `order-tickets` genera el ticket
   (`GET /api/orders/{id}/ticket`), `order-notificaciones` avisa y `order-auditoria` registra.
5. Si el stock queda ≤ umbral, `catalog-service` publica `StockBajo` en `pedidos360.inventario.eventos` (clave = `productId`, compactado).
   Lo leen `catalog-stock-alerts` (guarda la alerta: `GET /api/catalog/alerts`) y `order-stock-watch` (pedidos abiertos con ese producto).

## Flujo 3 – Streaming (Kafka Streams)
`catalog-service` agrega la demanda por producto en ventanas de 5 minutos y publica el resultado en `pedidos360.analitica.demanda`.
Detalle: `docs/KAFKA-STREAMS.md`. Más sobre tópicos, grupos y monitoreo: `docs/KAFKA-ARQUITECTURA.md`.

## Contrato del evento (`OrderEvent`)
`eventId, type (PedidoCreado | PedidoEstadoCambiado), version, occurredAt, orderId, customerId, customerEmail, previousStatus, status, total, items[]`
(IDs y datos mínimos, JSON; `eventId` permite la idempotencia).

## Manejo de errores en los consumidores Kafka
```
procesa OK ........................ commit del offset (ack-mode: record)
JSON/campos inválidos ............. Dead Letter Topic directo, sin reintentos      (no recuperable)
fallo recuperable (BD caída...) ... 3 intentos con backoff 500 ms → 1 s → 2 s → Dead Letter Topic
apagado del servicio .............. el offset no se confirmó: el mensaje se reprocesa al volver (at-least-once)
```
Cada mensaje al DLT deja un log `DLT <- mensaje descartado origen=<tópico>-<partición>@<offset> key=… causa=…`.
Todos los consumidores son idempotentes (`eventId` único en BD), porque Kafka entrega "al menos una vez".

## Mejora de producción: Transactional Outbox
Guardar el evento en una tabla `outbox` dentro de la misma transacción y publicarlo con un `@Scheduled`. Elimina el *dual write*
(si el proceso muere entre el commit y el envío a Kafka, hoy el evento se pierde).
