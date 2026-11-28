package com.pedidos360.order.service;

import com.pedidos360.order.event.OrderEvent;
import com.pedidos360.order.model.OrderTicket;
import com.pedidos360.order.repository.OrderTicketRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.StringJoiner;

/**
 * Genera el ticket (comprobante) de un pedido aceptado. Lo invoca el consumer group order-tickets (Kafka).
 * Idempotente: un pedido tiene un unico ticket (order_id UNIQUE).
 */
@Service
public class TicketService {

    private static final Logger log = LoggerFactory.getLogger(TicketService.class);

    private final OrderTicketRepository ticketRepository;

    public TicketService(OrderTicketRepository ticketRepository) {
        this.ticketRepository = ticketRepository;
    }

    @Transactional
    public OrderTicket generate(OrderEvent event) {
        if (ticketRepository.existsByOrderId(event.orderId())) {
            log.info("Ticket del pedido {} ya existe, se ignora el duplicado", event.orderId());
            return ticketRepository.findByOrderId(event.orderId()).orElseThrow();
        }

        String content = render(event);
        OrderTicket ticket = new OrderTicket();
        ticket.setOrderId(event.orderId());
        ticket.setContent(content);

        OrderTicket saved = ticketRepository.save(ticket);
        log.info("Ticket generado pedido={} total={}", event.orderId(), event.total());
        return saved;
    }

    private String render(OrderEvent event) {
        StringJoiner sj = new StringJoiner("\n");
        sj.add("=== PEDIDOS360 - TICKET ===");
        sj.add("Pedido: #" + event.orderId());
        sj.add("Cliente: " + event.customerEmail());
        sj.add("Estado: " + event.status());
        sj.add("---------------------------");
        if (event.items() != null) {
            for (OrderEvent.Item item : event.items()) {
                sj.add(item.quantity() + " x " + item.productName() + " @ " + item.unitPrice());
            }
        }
        sj.add("---------------------------");
        sj.add("TOTAL: " + event.total());
        return sj.toString();
    }
}
