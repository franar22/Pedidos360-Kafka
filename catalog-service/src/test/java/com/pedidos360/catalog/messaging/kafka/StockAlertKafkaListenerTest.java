package com.pedidos360.catalog.messaging.kafka;

import com.pedidos360.catalog.messaging.StockAlertEvent;
import com.pedidos360.catalog.messaging.kafka.consumer.StockAlertKafkaListener;
import com.pedidos360.catalog.messaging.kafka.support.NonRecoverableEventException;
import com.pedidos360.catalog.model.StockAlert;
import com.pedidos360.catalog.repository.StockAlertRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Consumidor Kafka de alertas de stock: guarda una vez, ignora duplicados y rechaza eventos invalidos. */
@ExtendWith(MockitoExtension.class)
class StockAlertKafkaListenerTest {

    private static final String TOPIC = "pedidos360.inventario.eventos";

    @Mock
    private StockAlertRepository repository;

    private static ConsumerRecord<String, StockAlertEvent> record(StockAlertEvent event) {
        return new ConsumerRecord<>(TOPIC, 0, 0L, "7", event);
    }

    private static StockAlertEvent event(String eventId, Long productId, String name) {
        return new StockAlertEvent(eventId, StockAlertEvent.TYPE, 1, Instant.now(), productId, name, 2, 5);
    }

    @Test
    void savesNewAlert() {
        when(repository.existsByEventId("e1")).thenReturn(false);

        new StockAlertKafkaListener(repository).onStockAlert(record(event("e1", 7L, "Teclado")));

        ArgumentCaptor<StockAlert> saved = ArgumentCaptor.forClass(StockAlert.class);
        verify(repository).save(saved.capture());
        assertEquals("e1", saved.getValue().getEventId());
        assertEquals(7L, saved.getValue().getProductId());
    }

    @Test
    void duplicateEventIsIgnored() {
        when(repository.existsByEventId("e1")).thenReturn(true);

        new StockAlertKafkaListener(repository).onStockAlert(record(event("e1", 7L, "Teclado")));

        verify(repository, never()).save(any());
    }

    @Test
    void invalidEventGoesToDeadLetterWithoutRetries() {
        StockAlertKafkaListener listener = new StockAlertKafkaListener(repository);

        assertThrows(NonRecoverableEventException.class,
                () -> listener.onStockAlert(record(event(null, 7L, "Teclado"))));
        verify(repository, never()).save(any());
    }

    @Test
    void tombstoneIsIgnored() {
        new StockAlertKafkaListener(repository).onStockAlert(record(null));

        verify(repository, never()).save(any());
    }
}
