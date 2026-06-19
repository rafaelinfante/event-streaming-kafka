package net.rafaelinfante.eventstreaming.simulator;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "simulator")
public record SimulatorProperties(String baseUrl, int ordersPerSecond, double poisonRate, boolean enabled) {

    public SimulatorProperties {
        if (baseUrl == null) {
            baseUrl = "http://localhost:8080";
        }
        if (ordersPerSecond <= 0) {
            ordersPerSecond = 4;
        }
    }
}
