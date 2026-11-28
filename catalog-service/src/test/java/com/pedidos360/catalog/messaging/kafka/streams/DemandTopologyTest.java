package com.pedidos360.catalog.messaging.kafka.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.catalog.messaging.kafka.dto.OrderEventMessage;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prueba la topologia de Kafka Streams SIN Kafka: TopologyTestDriver simula el procesamiento en memoria.
 */
class DemandTopologyTest {

    private static final String IN = "pedidos-test";
    private static final String OUT = "demanda-test";

    private TopologyTestDriver driver;
    private TestInputTopic<String, OrderEventMessage> input;
    private TestOutputTopic<String, ProductWindowDemand> output;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
        JsonSerde<OrderEventMessage> orderSerde = DemandTopology.orderSerde(mapper);
        JsonSerde<ProductWindowDemand> demandSerde = DemandTopology.demandSerde(mapper);

        StreamsBuilder builder = new StreamsBuilder();
        DemandTopology.build(builder, IN, OUT, Duration.ofMinutes(5), orderSerde, demandSerde);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "demand-topology-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put("statestore.cache.max.bytes", 0);
        driver = new TopologyTestDriver(builder.build(), props);

        input = driver.createInputTopic(IN, new StringSerializer(), orderSerde.serializer());
        output = driver.createOutputTopic(OUT, new StringDeserializer(), demandSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void sumaUnidadesPorProductoDentroDeLaMismaVentana() {
        input.pipeInput("1", created(1L, item(7L, 3), item(8L, 1)), Instant.parse("2026-11-26T10:01:00Z"));
        input.pipeInput("2", created(2L, item(7L, 2)), Instant.parse("2026-11-26T10:03:00Z"));

        List<KeyValue<String, ProductWindowDemand>> results = output.readKeyValuesToList();
        ProductWindowDemand lastForProduct7 = results.stream()
                .filter(kv -> "7".equals(kv.key))
                .reduce((first, second) -> second)
                .orElseThrow().value;

        assertEquals(5L, lastForProduct7.units());
        assertEquals("2026-11-26T10:00:00Z", lastForProduct7.windowStart());
        assertEquals("2026-11-26T10:05:00Z", lastForProduct7.windowEnd());
    }

    @Test
    void unaVentanaNuevaEmpiezaDeCero() {
        input.pipeInput("1", created(1L, item(7L, 3)), Instant.parse("2026-11-26T10:01:00Z"));
        input.pipeInput("2", created(2L, item(7L, 4)), Instant.parse("2026-11-26T10:07:00Z"));

        List<KeyValue<String, ProductWindowDemand>> results = output.readKeyValuesToList();
        ProductWindowDemand last = results.get(results.size() - 1).value;

        assertEquals(4L, last.units());
        assertEquals("2026-11-26T10:05:00Z", last.windowStart());
    }

    @Test
    void loscambiosDeEstadoNoSumanDemandaPeroSiCuentanComoTransicion() {
        input.pipeInput("1", created(1L, item(7L, 3)), Instant.parse("2026-11-26T10:01:00Z"));
        input.pipeInput("1", statusChange(1L, "PENDIENTE", "ACEPTADO"), Instant.parse("2026-11-26T10:02:00Z"));

        List<KeyValue<String, ProductWindowDemand>> results = output.readKeyValuesToList();
        assertEquals(1, results.size());
        assertEquals(3L, results.get(0).value.units());

        KeyValueStore<String, Long> statusStore = driver.getKeyValueStore(DemandTopology.STORE_STATUS);
        assertEquals(1L, statusStore.get("PENDIENTE"));
        assertEquals(1L, statusStore.get("ACEPTADO"));
    }

    @Test
    void eventosInvalidosSeIgnoranSinRomperElStream() {
        input.pipeInput("x", new OrderEventMessage("e-x", OrderEventMessage.TYPE_CREATED, 1, Instant.now(),
                null, null, null, null, "PENDIENTE", BigDecimal.ONE, List.of(item(7L, 1))),
                Instant.parse("2026-11-26T10:01:00Z"));
        input.pipeInput("1", created(1L, item(9L, 2)), Instant.parse("2026-11-26T10:02:00Z"));

        List<KeyValue<String, ProductWindowDemand>> results = output.readKeyValuesToList();
        assertFalse(results.isEmpty());
        assertTrue(results.stream().allMatch(kv -> "9".equals(kv.key)));
    }

    private static OrderEventMessage.Item item(Long productId, int quantity) {
        return new OrderEventMessage.Item(productId, "Producto " + productId, quantity, BigDecimal.valueOf(1000));
    }

    private static OrderEventMessage created(Long orderId, OrderEventMessage.Item... items) {
        return new OrderEventMessage("evt-" + orderId, OrderEventMessage.TYPE_CREATED, 1, Instant.parse("2026-11-26T10:00:00Z"),
                orderId, "cliente", "c@correo.cl", null, "PENDIENTE", BigDecimal.valueOf(5000), List.of(items));
    }

    private static OrderEventMessage statusChange(Long orderId, String previous, String status) {
        return new OrderEventMessage("evt-" + orderId + "-" + status, "PedidoEstadoCambiado", 1,
                Instant.parse("2026-11-26T10:00:00Z"), orderId, "cliente", "c@correo.cl", previous, status,
                BigDecimal.valueOf(5000), List.of());
    }
}
