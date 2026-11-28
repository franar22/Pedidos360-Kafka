# Despliegue en AWS (EC2 + RDS + Cognito + API Gateway + Amplify)

Reutiliza lo de la Prueba 1: **User Pool de Cognito**, **RDS MySQL** y **Amplify**. Región `us-east-1`.
Aquí corren en la EC2, con `docker compose`: 3 Zookeeper, 3 brokers Kafka, Kafka UI y los 3 microservicios.
**Primero prueba todo en local** (README, "Inicio rápido"); en AWS es el mismo `docker-compose.yml` cambiando el `.env`.

## 0. Subir el proyecto a GitHub
`.gitignore` ya excluye `.env`, `target/` y `node_modules/`.

## 1. EC2
1. EC2 → *Launch instance*: Amazon Linux 2023, **t3.large** (8 GB: Kafka x6 contenedores + 3 JVM; con 4 GB se cae), disco **≥ 20 GB**, key pair.
2. Security Group (o `infra/aws/05-security-group-ports.sh`): 22 y **8090 (Kafka UI, sin login) solo desde tu IP**; 8081, 8082 y 8084 abiertos (API Gateway no tiene IP fija).
3. RDS (Prueba 1): en su Security Group permitir **3306** desde el SG de la EC2.
4. En la EC2: `bash infra/aws/00-ec2-bootstrap.sh`, cerrar/abrir sesión, clonar/subir el proyecto.
5. `cp .env.example .env` y edita **solo** estas líneas:
   ```
   COMPOSE_PROFILES=                  # vacío: no levanta el MySQL local
   DB_HOST=<endpoint de tu RDS>
   DB_USER=admin
   DB_PASSWORD=<password de RDS>
   KAFKA_EXTERNAL_HOST=<IP elástica o DNS público de la EC2>
   CORS_ALLOWED_ORIGINS=http://localhost:5173,<URL de Amplify>
   ```
   (`COGNITO_ISSUER_URI` ya trae el User Pool de la Prueba 1.)
6. `docker compose up -d --build` (la primera vez tarda ~8-15 min compilando).
7. Verificar: `docker compose ps` (todo *healthy*; `kafka-init` en *Exited (0)*), `docker compose logs kafka-init`,
   `curl localhost:8081/api/catalog/health`, y Kafka UI en `http://<ip-ec2>:8090` (3 brokers, tópicos con 3 particiones y 3 réplicas).

Si la EC2 es la misma de una prueba anterior: `docker compose down` en la carpeta vieja antes de levantar este proyecto
(los nombres de contenedor chocarían), y revisa `df -h /` (≥ 6 GB libres).

## 2. API Gateway (API Manager) con JWT de Cognito
```bash
EC2_HOST=ec2-xx-xx-xx-xx.compute-1.amazonaws.com \
FRONTEND_ORIGIN=https://360pedidos.d3okqezea05os0.amplifyapp.com \
bash infra/aws/03-create-api-gateway.sh
```
Crea el HTTP API `pedidos360-api`, el *authorizer* JWT de Cognito, las rutas `/api/catalog`, `/api/orders`, `/api/kafka` y CORS.
(Si ya existía un API anterior con una ruta `/api/rabbit`, bórrala o recrea el API.)

## 3. Frontend (Amplify)
En Amplify → *Environment variables*: `VITE_API_URL` = URL del API nuevo, `VITE_COGNITO_AUTHORITY`, `VITE_COGNITO_CLIENT_ID`. Re-desplegar.
Los usuarios de Cognito (admin / operador / cliente) y sus grupos son los de la Prueba 1.

## Despliegue automático (opcional)
`bash infra/aws/deploy-all.sh` desde CloudShell hace los pasos anteriores (Security Group, EC2 con Docker, `.env`, API Gateway y Amplify).

## Migrar datos del monolito (opcional)
Levanta los servicios una vez (crean tablas) y ejecuta `infra/sql/03-migrate-from-monolith.sql` contra el RDS.

## Troubleshooting
| Síntoma | Causa / solución |
|---|---|
| Un broker no arranca / contenedores se reinician | Falta de RAM (necesita 8 GB) o los Zookeeper aún no están *healthy*: espera 1-2 min |
| `kafka-init` sale con error | Los brokers no estaban listos: `docker compose up -d kafka-init` |
| Un servicio Java se reinicia | `docker logs <servicio>`; suele ser `DB_PASSWORD` o el SG de RDS sin 3306 desde la EC2 |
| `Connection timed out` a RDS | SG de RDS sin regla 3306 desde la EC2 |
| 401 desde API Gateway | Falta el token o `Audience`/`Issuer` del authorizer no coinciden con tu App Client. El frontend envía el *id_token* |
| 403 en `/api/kafka/**` | Solo el grupo **ADMIN** de Cognito |
| 503 "El catálogo no está disponible" | `catalog-service` caído o `CATALOG_SERVICE_URL` incorrecta |
| Kafka UI no carga | El puerto 8090 no está abierto para tu IP actual (puede haber cambiado) |
| Mensajes "desaparecen" | Revisa el tópico `pedidos360.dlt` en Kafka UI |
| Con `KAFKA_EXTERNAL_HOST=localhost` en la EC2 | Solo afecta a clientes de fuera de Docker; los microservicios y Kafka UI usan la red interna |

## Limpieza (costos)
Detén la EC2 (Stop, la IP elástica se mantiene) y el RDS al terminar. La t3.large cuesta el doble que una t3.medium.
