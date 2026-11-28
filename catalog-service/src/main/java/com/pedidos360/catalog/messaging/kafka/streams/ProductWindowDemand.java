package com.pedidos360.catalog.messaging.kafka.streams;

/**
 * Resultado de la agregacion de Kafka Streams: unidades pedidas de un producto dentro de una ventana de tiempo.
 * Se publica en el topico de salida (pedidos360.analitica.demanda) con key = productId.
 * Las fechas van como texto ISO-8601 (UTC) para que cualquier consumidor las lea sin configuracion extra.
 */
public record ProductWindowDemand(
        String productId,
        String windowStart,
        String windowEnd,
        long units) {
}
