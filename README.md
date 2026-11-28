# Pedidos360 – Microservicios (Prueba 3 · Kafka · Cloud Native I)

Monolito Spring Boot de la Prueba 1 separado en **3 microservicios** que se comunican con **Apache Kafka**
(3 Zookeeper + 3 brokers + Kafka UI + Kafka Streams), manteniendo lo que ya usabas: **Cognito, RDS MySQL, API Gateway y Amplify**.
Kafka es el **único** sistema de mensajería (se eliminó RabbitMQ, SNS/SQS y la Lambda de email de las pruebas anteriores).

```
                       Amplify (React)  ──login──▶  Cognito (JWT)
                              │  Bearer JWT
                              ▼
               API Gateway (HTTP API + authorizer JWT)
        ┌─────────────────────┼─────────────────────┐
 /api/catalog/**       /api/orders/**          /api/kafka/**
        ▼                     ▼                      ▼
 catalog-service ◀─REST─ order-service        kafka-admin-service
  (8081) db_catalog      (8082) db_orders       (8084) · solo ADMIN
     │   ▲                 │   ▲                      │ AdminClient: tópicos, config,
     │   │                 │   │                      │ consumer groups, lag
     ▼   │                 ▼   │                      ▼
 ┌──────────────── Kafka: 3 Zookeeper + 3 brokers (RF 3, min.insync.replicas 2) ──────────────┐
 │ pedidos360.pedidos.eventos     (3 part.)  order ─▶ catalog (demanda + Streams)               │
 │                                                    └▶ order: notificaciones · tickets · auditoría │
 │ pedidos360.inventario.eventos  (3 part., compactado)  catalog ─▶ order (stock-watch) y catalog (alertas) │
 │ pedidos360.analitica.demanda   salida de Kafka Streams (ventanas de 5 min)                    │
 │ pedidos360.dlt                 mensajes que fallaron tras los reintentos                      │
 └──────────────────────────────────────────────────────────────────────────────────────────────┘
                                  Kafka UI (:8090)
```

Todo explicado (roles, tolerancia a fallos, tópicos, consumer groups, monitoreo y guion de presentación) en
**[docs/KAFKA-ARQUITECTURA.md](docs/KAFKA-ARQUITECTURA.md)** y **[docs/KAFKA-STREAMS.md](docs/KAFKA-STREAMS.md)**.

## Qué cambió respecto a la versión con RabbitMQ

| Antes | Ahora |
|---|---|
| RabbitMQ (cola `notificaciones`, topic `pedido.#`) | Consumer group `order-notificaciones` sobre `pedidos360.pedidos.eventos` |
| RabbitMQ (cola `tickets`, direct `ticket.generar`) | Consumer group `order-tickets` (genera el ticket cuando el estado es ACEPTADO) |
| RabbitMQ (cola `inventario`, `inventario.stock.bajo`) | Consumer group `catalog-stock-alerts` sobre `pedidos360.inventario.eventos` |
| SNS → SQS auditoría (`@SqsListener`) | Consumer group `order-auditoria` |
| DLQ de cada cola | Un solo Dead Letter Topic: `pedidos360.dlt` (reintentos con backoff y luego DLT) |
| `rabbit-admin-service` (8083) | Eliminado (queda `kafka-admin-service`, 8084) |
| SNS/SQS/S3, Lambda de email, alarmas SQS | Eliminados (los tickets se guardan en la BD) |

## Microservicios

| Microservicio | Qué contiene |
|---|---|
| `catalog-service` (8081) | Productos, stock, reserva/devolución atómica; analítica de demanda (consumidor + **Kafka Streams**); alertas de stock bajo |
| `order-service` (8082) | Pedidos, máquina de estados; productor de eventos; consumidores de notificaciones, tickets, auditoría y stock bajo |
| `kafka-admin-service` (8084) | API REST para crear/listar/modificar/eliminar tópicos y configuraciones, ver consumer groups y lag |
| `frontend/` | React + Vite (Amplify). Sin cambios |

Decisiones clave:
* **Base de datos por servicio** (`db_catalog`, `db_orders`). No hay FK entre servicios.
* **Aceptar un pedido es síncrono hacia el catálogo** (`POST /api/catalog/stock/reserve`) porque la regla "no se acepta sin stock"
  necesita respuesta inmediata. Si luego falla guardar el estado, `order-service` compensa devolviendo el stock.
* **Lo no crítico es asíncrono** (Kafka): notificaciones, tickets, alertas de stock, auditoría y analítica.
* **La mensajería nunca rompe el negocio**: los eventos se publican *después del commit*; si Kafka está caído el pedido igual se guarda.
* Cada servicio **valida el JWT de Cognito** por su cuenta (además del authorizer de API Gateway).
* Secretos fuera del código: todo viaja por variables de entorno (`.env`).

## Estructura

```
Prueba3-Kafka/
├─ catalog-service/  order-service/  kafka-admin-service/    (Maven, Spring Boot 3.5.7, Java 21, Dockerfile c/u)
├─ frontend/                       React + Vite (Amplify)
├─ infra/
│  ├─ kafka/                       docker-compose.kafka.yml · docker-compose.kafka-ui.yml · create-topics.sh · demo-tolerancia-fallos.sh
│  ├─ aws/                         EC2, API Gateway, security group, despliegue automático
│  └─ sql/                         esquemas y migración desde el monolito
├─ docs/                           KAFKA-ARQUITECTURA.md · KAFKA-STREAMS.md · DESPLIEGUE-AWS.md · MAPEO-RUBRICAS.md · pruebas.http
├─ docker-compose.yml              TODO: Kafka (3 ZK + 3 brokers + UI) + 3 microservicios (+ MySQL local)
└─ .env.example
```

## Inicio rápido (local, solo Docker)

```bash
cp .env.example .env            # Windows PowerShell: copy .env.example .env   (no hace falta editar nada)
docker compose up -d --build
docker compose ps               # todo healthy; kafka-init termina en "Exited (0)" (es normal)
```
El `.env.example` ya viene configurado para local (MySQL en contenedor, `COMPOSE_PROFILES=local-db`).
La primera vez tarda varios minutos (compila 3 imágenes Java y descarga las de Kafka). Necesita ~8 GB de RAM para Docker.

| URL | Qué es |
|---|---|
| http://localhost:8090 | **Kafka UI**: brokers, tópicos, mensajes, consumer groups, lag |
| http://localhost:8081/api/catalog/health · :8082/api/orders/health · :8084/api/kafka/health | Salud de los servicios |
| http://localhost:8081/doc/swagger-ui.html (8082, 8084) | Swagger |

Los endpoints de negocio exigen un JWT de Cognito (sin token verás 401); la salud y Kafka UI no. Para probar con token: `docs/pruebas.http`.
Solo Kafka: `docker compose -f infra/kafka/docker-compose.kafka.yml up -d`. Demo de tolerancia a fallos: `bash infra/kafka/demo-tolerancia-fallos.sh`.
Compilar sin Docker: `cd catalog-service && mvn clean package` (igual en los otros). Si un test te estorba: `-DskipTests`.

## Despliegue en AWS (EC2 + Cognito + API Gateway)
Paso a paso en **[docs/DESPLIEGUE-AWS.md](docs/DESPLIEGUE-AWS.md)**. Resumen:
1. EC2 **t3.large** → `00-ec2-bootstrap.sh` → subir proyecto.
2. `.env` de la EC2: `COMPOSE_PROFILES=` (vacío), `DB_HOST/DB_USER/DB_PASSWORD` de RDS, `KAFKA_EXTERNAL_HOST=<IP de la EC2>`.
3. `docker compose up -d --build`.
4. `03-create-api-gateway.sh` (API Manager + JWT Cognito + rutas) → URL en el frontend (Amplify).

## Mapeo a las rúbricas
Ver **[docs/MAPEO-RUBRICAS.md](docs/MAPEO-RUBRICAS.md)**.
