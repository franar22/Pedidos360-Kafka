package com.pedidos360.catalog.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.catalog.messaging.kafka.dto.OrderEventMessage;
import com.pedidos360.catalog.messaging.kafka.streams.DemandTopology;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.StreamsBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Configuracion de KAFKA STREAMS de catalog-service.
 *  - Las direcciones de los brokers se toman de spring.kafka.bootstrap-servers (la misma variable que usan
 *    los productores y consumidores), asi no hay nada duplicado.
 *  - application.id = nombre del "consumer group" de la aplicacion Streams (y prefijo de sus topicos internos).
 *  - replication.factor=3: los topicos internos (changelog y repartition) quedan replicados en los 3 brokers,
 *    igual que los topicos de negocio.
 *  - Mensajes ilegibles (JSON roto): LogAndContinue los registra y sigue; el @KafkaListener normal ya los manda al DLT.
 *  - Se desactiva con PEDIDOS360_KAFKA_STREAMS_ENABLED=false (o PEDIDOS360_KAFKA_ENABLED=false).
 */
@Configuration
@EnableKafkaStreams
@ConditionalOnProperty(prefix = "pedidos360.kafka", name = {"enabled", "streams.enabled"},
        havingValue = "true", matchIfMissing = true)
public class KafkaStreamsConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaStreamsConfig.class);

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration kafkaStreamsConfiguration(
            KafkaProperties kafkaProperties,
            @Value("${pedidos360.kafka.streams.application-id:catalog-demand-streams}") String applicationId,
            @Value("${pedidos360.kafka.streams.replication-factor:3}") int replicationFactor,
            @Value("${pedidos360.kafka.streams.state-dir:/tmp/kafka-streams}") String stateDir) {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, replicationFactor);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        // Para la demo: cada actualizacion se publica de inmediato (sin cache) y se confirma cada segundo.
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        props.put("statestore.cache.max.bytes", 0);
        // Un mensaje ilegible no debe detener el procesamiento.
        props.put("default.deserialization.exception.handler", LogAndContinueExceptionHandler.class.getName());
        return new KafkaStreamsConfiguration(props);
    }

    /** Registra la topologia. Spring Kafka la arranca despues de crear todos los beans. */
    @Bean
    public KStream<String, OrderEventMessage> demandStream(
            StreamsBuilder builder,
            StreamsBuilderFactoryBean factoryBean,
            ObjectMapper objectMapper,
            KafkaNamesProperties names,
            @Value("${pedidos360.kafka.topics.demanda:pedidos360.analitica.demanda}") String demandTopic,
            @Value("${pedidos360.kafka.streams.window-minutes:5}") long windowMinutes) {
        // Si un hilo falla por un error inesperado (por ejemplo, un broker que se reinicia) se reemplaza en vez de apagar todo.
        factoryBean.setStreamsUncaughtExceptionHandler(error -> {
            log.error("Kafka Streams: error no controlado, se reemplaza el hilo", error);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        log.info("Kafka Streams: topologia demanda entrada={} salida={} ventana={} min",
                names.topics().pedidos(), demandTopic, windowMinutes);
        return DemandTopology.build(builder,
                names.topics().pedidos(),
                demandTopic,
                Duration.ofMinutes(windowMinutes),
                DemandTopology.orderSerde(objectMapper),
                DemandTopology.demandSerde(objectMapper));
    }
}
