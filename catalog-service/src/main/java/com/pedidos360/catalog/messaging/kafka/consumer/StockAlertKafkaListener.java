package com.pedidos360.catalog.messaging.kafka.consumer;

import com.pedidos360.catalog.messaging.StockAlertEvent;
import com.pedidos360.catalog.messaging.kafka.support.NonRecoverableEventException;
import com.pedidos360.catalog.model.StockAlert;
import com.pedidos360.catalog.repository.StockAlertRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * CONSUMIDOR Kafka del dominio "inventario" en catalog-service: registra en la BD las alertas de stock bajo
 * que el propio catalogo publica (topico pedidos360.inventario.eventos, key = productId).
 *  - Grupo propio (catalog-stock-alerts): lee el topico de forma independiente de order-service (order-stock-watch).
 *  - Idempotente: Kafka entrega "al menos una vez"; si el eventId ya fue procesado no se duplica la alerta.
 *  - Errores: no se capturan aqui; los maneja el DefaultErrorHandler (reintentos con backoff -> Dead Letter Topic).
 */
@Component
@ConditionalOnProperty(prefix = "pedidos360", name = {"kafka.enabled", "messaging.consumers-enabled"},
        havingValue = "true", matchIfMissing = true)
public class StockAlertKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(StockAlertKafkaListener.class);

    /** El tipo del valor de este listener es StockAlertEvent (el default del application.yml es el de pedidos). */
    private static final String STOCK_EVENT_TYPE =
            "spring.json.value.default.type=com.pedidos360.catalog.messaging.StockAlertEvent";

    private final StockAlertRepository alertRepository;

    public StockAlertKafkaListener(StockAlertRepository alertRepository) {
        this.alertRepository = alertRepository;
    }

    @KafkaListener(id = "${pedidos360.kafka.groups.stock-alerts}",
            topics = "${pedidos360.kafka.topics.inventario}",
            groupId = "${pedidos360.kafka.groups.stock-alerts}",
            concurrency = "${pedidos360.kafka.consumer.concurrency:3}",
            properties = STOCK_EVENT_TYPE)
    public void onStockAlert(ConsumerRecord<String, StockAlertEvent> record) {
        log.debug("Kafka recibido topic={} partition={} offset={} key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        StockAlertEvent event = record.value();
        if (event == null) {   // tombstone (compactacion): nada que procesar
            return;
        }
        if (event.eventId() == null || event.productId() == null || event.productName() == null) {
            throw new NonRecoverableEventException("Faltan campos obligatorios (eventId, productId, productName)");
        }

        if (alertRepository.existsByEventId(event.eventId())) {
            log.info("StockBajo eventId={} ya procesado, se ignora el duplicado", event.eventId());
            return;
        }

        StockAlert alert = new StockAlert();
        alert.setEventId(event.eventId());
        alert.setProductId(event.productId());
        alert.setProductName(event.productName());
        alert.setStock(event.stock());
        alert.setThreshold(event.threshold());
        try {
            alertRepository.save(alert);
        } catch (DataIntegrityViolationException duplicate) {
            log.info("StockBajo eventId={} duplicado concurrente, se ignora", event.eventId());
            return;
        }

        log.warn("ALERTA STOCK BAJO producto={} ({}) stock={} umbral={}",
                event.productName(), event.productId(), event.stock(), event.threshold());
    }
}
