# Kafka Streams en Pedidos360

## 1. Qué es y qué agrega
Hasta ahora el proyecto usaba Kafka con **productores y consumidores** (`@KafkaListener`): cada evento se procesa
uno a uno y se guarda en la base de datos. **Kafka Streams** es una librería para **procesar el flujo de eventos de forma continua**:
filtrar, transformar, agrupar y **agregar por ventanas de tiempo**, manteniendo el estado dentro de la propia aplicación.

En `catalog-service` se agregó una topología de Streams que lee el **mismo tópico de pedidos**
(`pedidos360.pedidos.eventos`) con su propio `application.id` (`catalog-demand-streams`), por lo que **no afecta**
al consumidor que ya existía (`catalog-demand-analytics`): cada uno es un grupo distinto y recibe todos los eventos.

## 2. Topología
```
pedidos360.pedidos.eventos
   │
   ├─ filter(solo PedidoCreado) ─ flatMap(items → productId, unidades) ─ groupByKey
   │        ─ ventana tumbling de 5 min ─ reduce(suma)  ── store "demanda-por-producto-ventana"
   │                                                  └── toStream ─▶ pedidos360.analitica.demanda
   │
   └─ groupBy(status) ─ count ── store "transiciones-por-estado"
```
| Pieza | Para qué |
|---|---|
| `KStream` | Flujo infinito de eventos (cada evento es un hecho nuevo) |
| `flatMap` | Un pedido con N items se convierte en N pares (producto, unidades) |
| `groupByKey` + `windowedBy` | Agrupa por producto dentro de ventanas de tiempo de 5 minutos |
| `reduce` / `count` | Agregaciones continuas: se actualizan con cada evento |
| **State store** | Tabla local donde Streams guarda el resultado (en memoria en este proyecto) |
| Tópico de salida | `pedidos360.analitica.demanda`: cada actualización de una ventana se publica como evento |
| Interactive queries | La API REST lee directamente los stores (sin base de datos) |

## 3. Dónde está en el código
```
catalog-service/src/main/java/com/pedidos360/catalog/
├── messaging/kafka/streams/DemandTopology.java      ← la topología (filter, flatMap, ventanas, reduce, count)
├── messaging/kafka/streams/ProductWindowDemand.java ← evento de salida (producto, ventana, unidades)
├── config/KafkaStreamsConfig.java                   ← application.id, brokers, replicación 3, manejo de errores
├── service/StreamAnalyticsService.java              ← consulta los state stores
└── controller/StreamAnalyticsController.java        ← endpoints REST
catalog-service/src/test/.../streams/DemandTopologyTest.java  ← pruebas con TopologyTestDriver (sin Kafka)
infra/kafka/create-topics.sh                         ← crea el tópico de salida pedidos360.analitica.demanda
```

## 4. Tópicos que aparecerán en Kafka UI
Además de los de negocio, Kafka Streams crea **tópicos internos** (replicados x3 por `replication.factor=3`):
- `catalog-demand-streams-demanda-por-producto-ventana-changelog`: respaldo del store; permite reconstruirlo si el servicio se reinicia.
- `catalog-demand-streams-transiciones-por-estado-changelog`: igual, para el conteo por estado.
- `catalog-demand-streams-agrupar-demanda-producto-repartition` y `...agrupar-estado-repartition`: reparten los datos por la nueva clave (productId / status) antes de agrupar.

Son normales y se explican bien en la presentación: muestran que el estado **no se pierde** si el contenedor cae.

## 5. Endpoints (rol ADMIN u OPERADOR)
| Endpoint | Qué devuelve |
|---|---|
| `GET /api/catalog/analytics/stream/top-products?minutes=5&limit=5` | Productos con más unidades en la ventana actual (o en los últimos N minutos) |
| `GET /api/catalog/analytics/stream/orders-by-status` | Cuántas veces se llegó a cada estado de pedido |
| `GET /api/catalog/analytics/stream/state` | Estado del motor (`RUNNING`, `REBALANCING`, `ERROR`) |

## 6. Configuración (todo opcional, con valores por defecto)
Se leen como propiedades de Spring. Para cambiarlas, agrega la variable en el bloque `environment:` de `catalog-service` en `docker-compose.yml` (no vienen listadas porque los valores por defecto sirven).

| Variable de entorno | Por defecto | Efecto |
|---|---|---|
| `PEDIDOS360_KAFKA_STREAMS_ENABLED` | `true` | `false` apaga solo Kafka Streams |
| `PEDIDOS360_KAFKA_STREAMS_WINDOW_MINUTES` | `5` | Tamaño de la ventana |
| `PEDIDOS360_KAFKA_STREAMS_REPLICATION_FACTOR` | `3` | Réplicas de los tópicos internos |
| `PEDIDOS360_KAFKA_TOPICS_DEMANDA` | `pedidos360.analitica.demanda` | Tópico de salida |

## 7. Cómo demostrarlo (cuasi tiempo real)
1. Abre Kafka UI → `pedidos360.analitica.demanda` → Messages.
2. Crea un pedido desde la app (o publica un evento a mano).
3. En segundos aparece un mensaje con el producto, la ventana y las **unidades acumuladas**. Si creas otro pedido del mismo producto, llega otro mensaje con la suma actualizada.
4. En **Consumers** verás el grupo `catalog-demand-streams`, con su lag.
5. `GET /api/catalog/analytics/stream/top-products` muestra el mismo resultado leído del store.

## 8. Diferencia con el consumidor que ya existía
| | `@KafkaListener` + BD | Kafka Streams |
|---|---|---|
| Qué hace | Guarda cada evento y consulta con SQL | Agrega continuamente, con ventanas de tiempo |
| Dónde queda el resultado | Tabla `product_demand` (histórico total) | State store + tópico de salida (por ventana) |
| Pregunta que responde | "¿Qué productos se han pedido más en total?" | "¿Qué productos se piden más **ahora**?" |

## 9. Decisiones y limitaciones (para responder al profesor)
- **Stores en memoria** (no RocksDB): evita memoria nativa extra en la EC2. Al reiniciar se reconstruyen desde el changelog.
- **Una instancia de catalog-service**: el store local contiene todas las particiones. Con varias instancias habría que consultar a cada una (Streams ofrece metadatos para eso) y no está implementado.
- **Garantía at-least-once** (por defecto). `exactly_once_v2` es posible con 3 brokers, pero no se activó para no cambiar la configuración del clúster.
- **Ventana sin período de gracia**: un evento que llega muy tarde a una ventana ya cerrada se descarta.
- **Al arrancar por primera vez lee el tópico desde el principio**, así que reprocesa el historial retenido (7 días); es una demostración de que Kafka permite releer.
- **Mensajes ilegibles**: `LogAndContinue` los registra y sigue. El consumidor normal es el que los envía al DLT.
- **Qué cuenta `orders-by-status`**: el número de eventos que llevaron a cada estado desde que arrancó el stream, no cuántos pedidos están hoy en cada estado.
