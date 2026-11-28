package com.pedidos360.catalog.controller;

import com.pedidos360.catalog.dto.ApiResponseDTO;
import com.pedidos360.catalog.service.StreamAnalyticsService;
import com.pedidos360.catalog.service.StreamAnalyticsService.StreamsNotReadyException;
import com.pedidos360.catalog.service.StreamAnalyticsService.UnitsByProduct;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** Resultados de KAFKA STREAMS (ventanas de tiempo y conteos continuos), leidos de los state stores. */
@RestController
@RequestMapping("/api/catalog/analytics/stream")
@ConditionalOnProperty(prefix = "pedidos360.kafka", name = {"enabled", "streams.enabled"},
        havingValue = "true", matchIfMissing = true)
public class StreamAnalyticsController {

    private final StreamAnalyticsService service;

    public StreamAnalyticsController(StreamAnalyticsService service) {
        this.service = service;
    }

    /** Productos mas pedidos en la ventana de tiempo actual (o en los ultimos "minutes"). */
    @GetMapping("/top-products")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERADOR')")
    public ResponseEntity<ApiResponseDTO<List<UnitsByProduct>>> topProducts(
            @RequestParam(defaultValue = "0") long minutes,
            @RequestParam(defaultValue = "5") int limit) {
        try {
            List<UnitsByProduct> rows = service.topProducts(minutes, limit);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Productos mas pedidos por ventana de tiempo (Kafka Streams, ventana de "
                            + service.windowMinutes() + " min)", rows, (long) rows.size()));
        } catch (StreamsNotReadyException e) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(
                    new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(), e.getMessage(), List.of(), 0L));
        }
    }

    /** Cuantas veces se llego a cada estado de pedido (conteo continuo). */
    @GetMapping("/orders-by-status")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERADOR')")
    public ResponseEntity<ApiResponseDTO<Map<String, Long>>> ordersByStatus() {
        try {
            Map<String, Long> counts = service.transitionsByStatus();
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Transiciones por estado de pedido (Kafka Streams)", counts, (long) counts.size()));
        } catch (StreamsNotReadyException e) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(
                    new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(), e.getMessage(), Map.of(), 0L));
        }
    }

    /** Estado del motor de Kafka Streams (RUNNING, REBALANCING, ERROR...). Util para la demo. */
    @GetMapping("/state")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERADOR')")
    public ResponseEntity<ApiResponseDTO<Map<String, String>>> state() {
        return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                "Estado de Kafka Streams", Map.of("state", service.state())));
    }
}
