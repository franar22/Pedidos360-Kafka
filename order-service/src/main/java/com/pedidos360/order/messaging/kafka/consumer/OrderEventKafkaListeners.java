package com.pedidos360.order.messaging.kafka.consumer;

import com.pedidos360.order.event.OrderEvent;
import com.pedidos360.order.messaging.kafka.support.KafkaEventValidator;
import com.pedidos360.order.messaging.kafka.support.NonRecoverableEventException;
import com.pedidos360.order.model.OrderAuditLog;
import com.pedidos360.order.repository.OrderAuditLogRepository;
import com.pedidos360.order.service.TicketService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * CONSUMIDORES Kafka de los eventos de pedidos (topico pedidos360.pedidos.eventos) en order-service.
 * Tres consumer groups DISTINTOS leen el MISMO topico, cada uno de forma independiente (publicar/suscribir):
 *
 *   order-notificaciones : avisa al cliente cuando su pedido se crea o cambia de estado
 *   order-tickets        : genera el comprobante cuando el pedido pasa a ACEPTADO
 *   order-auditoria      : guarda la bitacora de cada evento
 *
 * Cada uno cumple una responsabilidad distinta sobre el mismo evento, sin acoplarse a los demas.
 * Errores: no se capturan aqui; los maneja el DefaultErrorHandler (reintentos con backoff -> Dead Letter Topic).
 * Todos son idempotentes porque Kafka entrega "al menos una vez".
 */
@Component
@ConditionalOnProperty(prefix = "pedidos360", name = {"kafka.enabled", "messaging.consumers-enabled"},
        havingValue = "true", matchIfMissing = true)
public class OrderEventKafkaListeners {

    private static final Logger log = LoggerFactory.getLogger(OrderEventKafkaListeners.class);
    /** El tipo del valor de estos listeners es OrderEvent (el default del application.yml es el de inventario). */
    private static final String ORDER_EVENT_TYPE = "spring.json.value.default.type=com.pedidos360.order.event.OrderEvent";

    private final KafkaEventValidator validator;
    private final TicketService ticketService;
    private final OrderAuditLogRepository auditLogRepository;
    private final String failureEmailDomain;

    public OrderEventKafkaListeners(KafkaEventValidator validator,
                                    TicketService ticketService,
                                    OrderAuditLogRepository auditLogRepository,
                                    @Value("${pedidos360.demo.failure-email-domain:}") String failureEmailDomain) {
        this.validator = validator;
        this.ticketService = ticketService;
        this.auditLogRepository = auditLogRepository;
        this.failureEmailDomain = failureEmailDomain;
    }

    // ------------------------------------------------------------------ notificaciones
    @KafkaListener(id = "${pedidos360.kafka.groups.notificaciones}",
            topics = "${pedidos360.kafka.topics.pedidos}",
            groupId = "${pedidos360.kafka.groups.notificaciones}",
            concurrency = "${pedidos360.kafka.consumer.concurrency:3}",
            properties = ORDER_EVENT_TYPE)
    public void onNotificacion(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = accept(record);
        if (event == null) {
            return;
        }
        // Prueba de DLT: correos del dominio configurado simulan una caida del proveedor de correo
        // -> 3 intentos con backoff -> Dead Letter Topic.
        if (!failureEmailDomain.isBlank() && event.customerEmail() != null
                && event.customerEmail().endsWith("@" + failureEmailDomain)) {
            throw new IllegalStateException("Proveedor de correo no disponible (fallo simulado para probar el DLT)");
        }
        log.info("NOTIFICACION -> {} | Pedido #{} paso a estado {} (total {})",
                event.customerEmail(), event.orderId(), event.status(), event.total());
    }

    // ------------------------------------------------------------------ tickets
    @KafkaListener(id = "${pedidos360.kafka.groups.tickets}",
            topics = "${pedidos360.kafka.topics.pedidos}",
            groupId = "${pedidos360.kafka.groups.tickets}",
            concurrency = "${pedidos360.kafka.consumer.concurrency:3}",
            properties = ORDER_EVENT_TYPE)
    public void onTicket(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = accept(record);
        if (event == null) {
            return;
        }
        if (!"ACEPTADO".equals(event.status())) {
            log.debug("Pedido {} en estado {}: no requiere ticket", event.orderId(), event.status());
            return;
        }
        ticketService.generate(event);   // idempotente: un ticket por pedido
    }

    // ------------------------------------------------------------------ auditoria
    @KafkaListener(id = "${pedidos360.kafka.groups.auditoria}",
            topics = "${pedidos360.kafka.topics.pedidos}",
            groupId = "${pedidos360.kafka.groups.auditoria}",
            concurrency = "${pedidos360.kafka.consumer.concurrency:3}",
            properties = ORDER_EVENT_TYPE)
    public void onAuditoria(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = accept(record);
        if (event == null) {
            return;
        }
        if (auditLogRepository.existsByEventId(event.eventId())) {
            log.info("Auditoria: eventId={} ya registrado, se ignora el duplicado", event.eventId());
            return;
        }
        OrderAuditLog entry = new OrderAuditLog();
        entry.setEventId(event.eventId());
        entry.setOrderId(event.orderId());
        entry.setEventType(event.type());
        entry.setPreviousStatus(event.previousStatus());
        entry.setStatus(event.status());
        try {
            auditLogRepository.save(entry);
            log.info("Auditoria: pedido={} {} -> {}", event.orderId(), event.previousStatus(), event.status());
        } catch (DataIntegrityViolationException duplicate) {
            log.info("Auditoria: eventId={} duplicado concurrente, se ignora", event.eventId());
        }
    }

    /** Valida campos obligatorios. Un evento invalido es NonRecoverable: va directo al DLT sin reintentos. */
    private OrderEvent accept(ConsumerRecord<String, OrderEvent> record) {
        log.debug("Kafka recibido topic={} partition={} offset={} key={}",
                record.topic(), record.partition(), record.offset(), record.key());
        OrderEvent event = record.value();
        if (event == null) {   // tombstone
            return null;
        }
        if (event.eventId() == null || event.orderId() == null || event.status() == null) {
            throw new NonRecoverableEventException("Faltan campos obligatorios (eventId, orderId, status)");
        }
        return event;
    }
}
