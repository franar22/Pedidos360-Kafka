package com.pedidos360.catalog.service;

import com.pedidos360.catalog.messaging.kafka.streams.DemandTopology;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Consulta los resultados de Kafka Streams directamente de sus "state stores" (interactive queries).
 * No usa la base de datos: lee el estado que Kafka Streams mantiene al procesar los eventos.
 * Nota: hay una sola instancia de catalog-service, asi que su store local contiene TODAS las particiones.
 */
@Service
@ConditionalOnProperty(prefix = "pedidos360.kafka", name = {"enabled", "streams.enabled"},
        havingValue = "true", matchIfMissing = true)
public class StreamAnalyticsService {

    public record UnitsByProduct(String productId, long units) {
    }

    /** Kafka Streams aun no esta en estado RUNNING (arrancando o rebalanceando). */
    public static class StreamsNotReadyException extends RuntimeException {
        public StreamsNotReadyException(String message) {
            super(message);
        }
    }

    private final StreamsBuilderFactoryBean factoryBean;
    private final long windowMinutes;

    public StreamAnalyticsService(StreamsBuilderFactoryBean factoryBean,
                                  @Value("${pedidos360.kafka.streams.window-minutes:5}") long windowMinutes) {
        this.factoryBean = factoryBean;
        this.windowMinutes = windowMinutes;
    }

    public String state() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        return streams == null ? "NOT_STARTED" : streams.state().name();
    }

    public long windowMinutes() {
        return windowMinutes;
    }

    /** Productos con mas unidades pedidas en las ultimas "minutes" (por defecto, una ventana). */
    public List<UnitsByProduct> topProducts(long minutes, int limit) {
        long lookBack = minutes <= 0 ? windowMinutes : minutes;
        ReadOnlyWindowStore<String, Long> store =
                store(DemandTopology.STORE_PRODUCTS, QueryableStoreTypes.<String, Long>windowStore());
        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(lookBack));

        Map<String, Long> totals = new HashMap<>();
        try (KeyValueIterator<Windowed<String>, Long> iterator = store.fetchAll(from, to)) {
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, Long> entry = iterator.next();
                totals.merge(entry.key.key(), entry.value, Long::sum);
            }
        }
        return totals.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(Math.max(1, limit))
                .map(e -> new UnitsByProduct(e.getKey(), e.getValue()))
                .toList();
    }

    /** Cuantas veces se llego a cada estado de pedido (cuenta de eventos desde que arranco el stream). */
    public Map<String, Long> transitionsByStatus() {
        ReadOnlyKeyValueStore<String, Long> store =
                store(DemandTopology.STORE_STATUS, QueryableStoreTypes.<String, Long>keyValueStore());
        Map<String, Long> result = new TreeMap<>();
        try (KeyValueIterator<String, Long> iterator = store.all()) {
            while (iterator.hasNext()) {
                KeyValue<String, Long> entry = iterator.next();
                result.put(entry.key, entry.value);
            }
        }
        return result;
    }

    private <T> T store(String name, QueryableStoreType<T> type) {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            throw new StreamsNotReadyException("Kafka Streams no esta listo (estado: " + state() + ")");
        }
        try {
            return streams.store(StoreQueryParameters.fromNameAndType(name, type));
        } catch (InvalidStateStoreException e) {
            throw new StreamsNotReadyException("El store '" + name + "' aun no esta disponible: " + e.getMessage());
        }
    }
}
