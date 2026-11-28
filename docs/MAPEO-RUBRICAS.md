# Mapeo a las rúbricas (Evaluaciones 5 y 6 – Kafka)

## Evaluación 5 – Encargo (código)

| Indicador (peso) | Dónde está | Cómo demostrarlo |
|---|---|---|
| Configuración completa del cliente Kafka (12%) | `application.yml` → `spring.kafka.*` (bootstrap servers de los 3 brokers por variable `KAFKA_BOOTSTRAP_SERVERS`, serializers, deserializers, `acks=all`, idempotencia, `group-id`, `auto-offset-reset`, `enable-auto-commit=false`, `CooperativeStickyAssignor`, timeouts) + `config/KafkaClientConfig.java` + `config/KafkaNamesProperties.java` (nombres de tópicos y grupos, centralizados). | Abrir `application.yml` de `order-service` / `catalog-service`. |
| Productores y consumidores con DTO sobre ambos tópicos (12%) | Pedidos: `KafkaOrderPublisher` (order) → `OrderEventKafkaListener` (catalog) y `OrderEventKafkaListeners` (order: notificaciones, tickets, auditoría). Inventario: `KafkaStockPublisher` (catalog) → `StockAlertKafkaListener` (order y catalog). DTO: `OrderEvent`/`OrderEventMessage`, `StockAlertEvent`/`StockAlertMessage`. | Kafka UI → *Messages* de ambos tópicos. |
| Microservicio administrador (6%) | `kafka-admin-service`: crear, listar, describir, modificar configuración, aumentar particiones, eliminar tópicos; grupos de consumidores; clúster. | Swagger `:8084/doc/swagger-ui.html`. |
| Productores correctos con DTO y serializers (14%) | `KafkaClientConfig.kafkaProducerFactory` (clave `StringSerializer`, valor JSON con `DelegatingByTypeSerializer`/`JsonSerializer`, `ObjectMapper` de Spring), `KafkaOrderPublisher`, `KafkaStockPublisher` (clave = id de negocio ⇒ orden por clave; publican **después del commit**). | Mostrar clave y valor JSON en Kafka UI. |
| Consumidores con `@KafkaListener` y lógica separada (14%) | `messaging/kafka/consumer/*Listener` solo leen/validan/delegan a `DemandAnalyticsService` (catalog) y `StockWatchService` (order). | Mostrar que los servicios de negocio no importan Kafka. |
| Manejo de errores (12%) | `KafkaClientConfig.kafkaErrorHandler`: reintentos con backoff exponencial, `DeadLetterPublishingRecoverer` → `pedidos360.dlt`, no recuperables directo al DLT; `ErrorHandlingDeserializer`; `KafkaEventValidator` (Bean Validation); logs con tópico/partición/offset; idempotencia por `eventId`. Tests: `KafkaEventValidationTest`, `DemandAnalyticsServiceTest`. | Publicar un JSON inválido (`pruebas.http` K12) y ver el DLT. |
| Parámetros de administración de tópicos (12%) | `infra/kafka/create-topics.sh`: particiones (3), replicación (3), `retention.ms`, `cleanup.policy` (`delete` / `compact,delete`), `min.insync.replicas`, `segment.ms`, `max.message.bytes`; mismos parámetros en `TopicCreateRequest` del admin. | Kafka UI → tópico → *Settings*. |
| Consumer groups (12%) | `catalog-demand-analytics`, `catalog-stock-alerts`, `order-notificaciones`, `order-tickets`, `order-auditoria` y `order-stock-watch` (concurrency 3 ⇒ reparte las 3 particiones); grupos distintos ⇒ cada servicio recibe todo; rebalanceo cooperativo. | Kafka UI → *Consumers*. |
| Administración con servicio/scripts: crear, actualizar, inspeccionar tópicos y grupos (6%) | `kafka-admin-service` (`/topics`, `/consumer-groups`, `/lag`, `/cluster`) + `create-topics.sh` + `demo-tolerancia-fallos.sh`. | `pruebas.http` K1–K11. |

Del enunciado general: **docker-compose funcional** para Kafka con Zookeeper y brokers (`infra/kafka/docker-compose.kafka.yml`) y para **Kafka UI** (`infra/kafka/docker-compose.kafka-ui.yml`); el `docker-compose.yml` de la raíz los reúne con los microservicios.

## Evaluación 6 – Presentación (checklist Kafka)

| Indicador (peso) | Qué mostrar / decir | Material |
|---|---|---|
| Arquitectura Kafka con Compose: 3 Zookeeper, 3 brokers, tolerancia a fallos (10%) | Diagrama, roles, quórum 2 de 3, RF 3, `min.insync.replicas=2`; `demo-tolerancia-fallos.sh`. | `docs/KAFKA-ARQUITECTURA.md` §1–2 |
| Justificar 2 tópicos × 3 particiones × 3 réplicas (10%) | Paralelismo (3 consumidores), orden por clave, resiliencia, reparto de líderes. | §3 |
| Kafka UI (5%) | Brokers, tópicos, particiones, mensajes, consumers. | §8 |
| Flujo completo de producción/consumo (12%) | Pedido → tópico → analítica; stock bajo → tópico → order-service. | §5 |
| Diseño de los eventos (6%) | Campos y para qué sirve cada uno. | §4 |
| Respuesta en cuasi tiempo real (12%) | Crear pedido y ver cambiar `top-products` y los logs al instante. | §5 |
| Administración de Kafka: particiones, réplicas, retention, consumer groups (15%) | Settings del tópico, `PUT /topics/{name}/config` para cambiar `retention.ms` en vivo. | §3, §7, §8 |
| Supervisión: offsets, lag, distribución (15%) | Kafka UI *Consumers* + `GET /consumer-groups/{id}/lag`; explicar cómo anticipar problemas. | §8 |
| Casos de uso (15%) | Tabla de casos de uso ↔ configuración. | §9 |

Otros ítems de la Evaluación 6:

| Debes mostrar | Cómo |
|---|---|
| API Manager creado y configurado hacia el backend | API Gateway → `pedidos360-api` → Routes (`/api/catalog|orders|kafka`) → Integrations (EC2). Script `03-create-api-gateway.sh`. |
| Frontend consume vía API Manager | Amplify con `VITE_API_URL` = URL del API Gateway; DevTools → Network. |
| API Manager valida JWT (rechaza/acepta) | `curl` sin token → 401; con token → 200 (`pruebas.http` #1 y #2). Authorizer `cognito-jwt`. |
| Tenant/IDaaS y usuarios | Cognito User Pool (Prueba 1): usuarios admin/operador/cliente y grupos. |
| Frontend usa OAuth2/OIDC y obtiene JWT | Login de Cognito (react-oidc-context) → token en `sessionStorage`. |
| Backend y frontend desplegados e integrados | EC2 (`docker compose ps`) + Amplify. |
| docker-compose levantando Kafka en la nube | `docker compose ps` en la EC2 con `zookeeper1-3`, `kafka1-3`, `kafka-ui`. |

> Nota: el enunciado de la Evaluación 6 también lista ítems de RabbitMQ (2 nodos en clúster, 3 colas con DLQ, exchanges direct y topic).
> Esta versión del proyecto **ya no incluye RabbitMQ**: esos ítems no se pueden mostrar. La mensajería asíncrona (notificaciones, tickets,
> auditoría) corre sobre Kafka con un Dead Letter Topic.
