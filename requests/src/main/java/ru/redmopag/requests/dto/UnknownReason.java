package ru.redmopag.requests.dto;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * Причина неизвестности наличия {@link AvailabilityResult#UNKNOWN}
 */
public enum UnknownReason {
    TIMEOUT("timeout", true),
    UNAVAILABLE("unavailable", true),
    BAD_REQUEST("bad_request", false),
    CIRCUIT_OPEN("circuit_open", false),
    BULKHEAD_FULL("bulkhead_full", false);

    private final String slug;
    private final boolean retryable;

    UnknownReason(String slug, boolean retryable) {
        this.slug = slug;
        this.retryable = retryable;
    }

    @JsonValue
    public String getSlug() {
        return slug;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
