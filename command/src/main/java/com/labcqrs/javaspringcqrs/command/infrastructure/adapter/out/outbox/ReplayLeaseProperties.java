package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("quarantine.replay.reservation")
public record ReplayLeaseProperties(Duration leaseDuration, Duration heartbeatInterval) {
    public ReplayLeaseProperties {
        if (heartbeatInterval.compareTo(Duration.ofMillis(1)) < 0
                || heartbeatInterval.compareTo(leaseDuration) >= 0) {
            throw new IllegalArgumentException("Expected 1ms <= heartbeat-interval < lease-duration");
        }
    }

    long leaseMicros() {
        return leaseDuration.toNanos() / 1_000;
    }
}
