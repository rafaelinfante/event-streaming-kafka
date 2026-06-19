package net.rafaelinfante.eventstreaming.simulator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Drives realistic load against the command API: places orders for catalog products, sprinkles in a
 * configurable share of unknown-product orders so the dead-letter topic fills, and walks a stream of
 * orders through payment, shipment and the occasional cancellation.
 */
@Component
class OrderSimulator {

    private static final Logger log = LoggerFactory.getLogger(OrderSimulator.class);
    private static final String UNKNOWN_PRODUCT = "SKU-9999";
    private static final String[] CARRIERS = {"DHL", "UPS", "FedEx", "An Post", "DPD"};
    private static final int MAX_PENDING = 1000;

    record CatalogView(String productId, String name, String category, long unitPriceMinor) {
    }

    record Line(String productId, int quantity, long unitPriceMinor) {
    }

    record PlaceRequest(String customerId, List<Line> lines) {
    }

    record ShipRequest(String carrier) {
    }

    record OrderAck(String orderId, int version, String status) {
    }

    private final SimulatorProperties props;
    private final RestClient restClient;
    private final AtomicReference<List<CatalogView>> catalog = new AtomicReference<>(List.of());
    private final Deque<String> awaitingPayment = new ConcurrentLinkedDeque<>();
    private final Deque<String> awaitingShipment = new ConcurrentLinkedDeque<>();

    OrderSimulator(SimulatorProperties props) {
        this.props = props;
        this.restClient = RestClient.builder().baseUrl(props.baseUrl()).build();
    }

    @Scheduled(fixedRate = 1000)
    void tick() {
        if (!props.enabled() || !ensureCatalog()) {
            return;
        }
        for (int i = 0; i < props.ordersPerSecond(); i++) {
            placeOne();
        }
        for (int i = 0; i < props.ordersPerSecond(); i++) {
            advanceOne();
        }
    }

    private boolean ensureCatalog() {
        if (!catalog.get().isEmpty()) {
            return true;
        }
        try {
            List<CatalogView> fetched = restClient.get().uri("/api/catalog").retrieve()
                    .body(new ParameterizedTypeReference<List<CatalogView>>() {
                    });
            if (fetched != null && !fetched.isEmpty()) {
                catalog.set(fetched);
                log.info("Loaded {} catalog products from {}", fetched.size(), props.baseUrl());
                return true;
            }
        } catch (RestClientException e) {
            log.debug("Catalog not ready yet: {}", e.getMessage());
        }
        return false;
    }

    private void placeOne() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<CatalogView> products = catalog.get();
        List<Line> lines = new ArrayList<>();
        int lineCount = random.nextInt(1, 4);
        for (int i = 0; i < lineCount; i++) {
            CatalogView product = products.get(random.nextInt(products.size()));
            lines.add(new Line(product.productId(), random.nextInt(1, 5), product.unitPriceMinor()));
        }
        if (random.nextDouble() < props.poisonRate()) {
            lines.add(new Line(UNKNOWN_PRODUCT, random.nextInt(1, 3), 9900));
        }

        OrderAck ack = postForAck(new PlaceRequest("cust-" + random.nextInt(1, 200), lines));
        if (ack != null) {
            offer(awaitingPayment, ack.orderId());
        }
    }

    private void advanceOne() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        String toPay = awaitingPayment.poll();
        if (toPay != null) {
            if (random.nextDouble() < 0.12) {
                postAction("/api/orders/" + toPay + "/cancellation", null);
            } else if (postAction("/api/orders/" + toPay + "/payment", null)) {
                offer(awaitingShipment, toPay);
            }
        }
        String toShip = awaitingShipment.poll();
        if (toShip != null) {
            postAction("/api/orders/" + toShip + "/shipment",
                    new ShipRequest(CARRIERS[random.nextInt(CARRIERS.length)]));
        }
    }

    private OrderAck postForAck(PlaceRequest request) {
        try {
            return restClient.post().uri("/api/orders").body(request).retrieve().body(OrderAck.class);
        } catch (RestClientException e) {
            return null;
        }
    }

    private boolean postAction(String uri, Object body) {
        try {
            RestClient.RequestBodySpec spec = restClient.post().uri(uri);
            if (body != null) {
                spec = spec.body(body);
            }
            spec.retrieve().toBodilessEntity();
            return true;
        } catch (RestClientException e) {
            // 409 (wrong state) or transient 5xx under load are expected; keep driving.
            return false;
        }
    }

    private static void offer(Deque<String> queue, String orderId) {
        if (queue.size() < MAX_PENDING) {
            queue.offer(orderId);
        }
    }
}
