package com.pedidos360.catalog.messaging.kafka.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.catalog.messaging.kafka.dto.OrderEventMessage;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.Stores;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * TOPOLOGIA de Kafka Streams (procesamiento continuo de eventos) de catalog-service.
 *
 * Entrada : topico de pedidos (pedidos360.pedidos.eventos), el MISMO que lee el @KafkaListener de analitica.
 *           Kafka Streams lo lee con su propio application.id (grupo distinto), asi que no se afectan entre si.
 *
 *   pedidos --+--> [solo PedidoCreado] --> flatMap(items) --> (productId, unidades)
 *             |        --> groupByKey --> ventana tumbling de N minutos --> reduce(suma)  [store "demanda-por-producto-ventana"]
 *             |        --> toStream --> topico de salida pedidos360.analitica.demanda
 *             |
 *             +--> [todos los eventos] --> groupBy(status) --> count                       [store "transiciones-por-estado"]
 *
 * Los stores se consultan por REST (interactive queries) desde StreamAnalyticsService.
 * Los stores son EN MEMORIA: Kafka Streams los reconstruye al arrancar leyendo el topico "changelog" interno,
 * y asi se evita el consumo de memoria nativa de RocksDB en la EC2.
 *
 * Esta clase es "pura" (no depende de Spring): se prueba con TopologyTestDriver sin necesitar Kafka.
 */
public final class DemandTopology {

    /** Store (ventana de tiempo): unidades pedidas por producto. */
    public static final String STORE_PRODUCTS = "demanda-por-producto-ventana";
    /** Store (clave-valor): cuantas veces el sistema llego a cada estado de pedido. */
    public static final String STORE_STATUS = "transiciones-por-estado";

    private DemandTopology() {
    }

    /** Serde JSON del evento de pedido: el valor llega sin cabeceras de tipo, por eso se fija el tipo destino. */
    public static JsonSerde<OrderEventMessage> orderSerde(ObjectMapper mapper) {
        return new JsonSerde<OrderEventMessage>(OrderEventMessage.class, mapper).ignoreTypeHeaders().noTypeInfo();
    }

    /** Serde JSON del resultado agregado que se publica en el topico de salida. */
    public static JsonSerde<ProductWindowDemand> demandSerde(ObjectMapper mapper) {
        return new JsonSerde<ProductWindowDemand>(ProductWindowDemand.class, mapper).ignoreTypeHeaders().noTypeInfo();
    }

    /**
     * Construye la topologia sobre el StreamsBuilder recibido.
     *
     * @return el stream de pedidos ya validado (Spring lo registra como bean; no se usa directamente)
     */
    public static KStream<String, OrderEventMessage> build(StreamsBuilder builder,
                                                           String ordersTopic,
                                                           String demandTopic,
                                                           Duration window,
                                                           Serde<OrderEventMessage> orderSerde,
                                                           Serde<ProductWindowDemand> demandSerde) {
        // 1) Fuente: se descartan tombstones y eventos sin los campos minimos.
        KStream<String, OrderEventMessage> orders = builder
                .stream(ordersTopic, Consumed.with(Serdes.String(), orderSerde))
                .filter((key, event) -> event != null && event.orderId() != null && event.status() != null);

        // La retencion del store de ventanas debe ser >= tamano de ventana.
        Duration retention = window.compareTo(Duration.ofHours(24)) > 0 ? window.multipliedBy(2) : Duration.ofHours(24);

        // 2) Demanda por producto en ventanas de tiempo (solo pedidos nuevos).
        orders
                .filter((key, event) -> OrderEventMessage.TYPE_CREATED.equals(event.type()) && event.items() != null)
                .flatMap((key, event) -> unitsByProduct(event))
                .groupByKey(Grouped.with("agrupar-demanda-producto", Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(window))
                .reduce(Long::sum,
                        Materialized.<String, Long>as(Stores.inMemoryWindowStore(STORE_PRODUCTS, retention, window, false))
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long()))
                .toStream()
                .map((windowedKey, units) -> KeyValue.pair(
                        windowedKey.key(),
                        new ProductWindowDemand(
                                windowedKey.key(),
                                windowedKey.window().startTime().toString(),
                                windowedKey.window().endTime().toString(),
                                units)))
                .to(demandTopic, Produced.with(Serdes.String(), demandSerde));

        // 3) Conteo de transiciones a cada estado (PENDIENTE, ACEPTADO, EN_PREPARACION, DESPACHADO, ...).
        orders
                .groupBy((key, event) -> event.status(), Grouped.with("agrupar-estado", Serdes.String(), orderSerde))
                .count(Materialized.<String, Long>as(Stores.inMemoryKeyValueStore(STORE_STATUS))
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()));

        return orders;
    }

    /** Un evento de pedido con N items se convierte en N pares (productId, unidades). */
    private static List<KeyValue<String, Long>> unitsByProduct(OrderEventMessage event) {
        List<KeyValue<String, Long>> result = new ArrayList<>();
        for (OrderEventMessage.Item item : event.items()) {
            if (item != null && item.productId() != null && item.quantity() != null) {
                result.add(KeyValue.pair(String.valueOf(item.productId()), item.quantity().longValue()));
            }
        }
        return result;
    }
}
