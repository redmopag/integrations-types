package ru.redmopag.requests.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record AvailabilityResponse(String sku, int quantity, AvailabilityResult result,
                                   UnknownReason reason, String detail) {

    public static AvailabilityResponse known(String sku, int quantity, boolean available) {
        return new AvailabilityResponse(sku, quantity,
                available ? AvailabilityResult.AVAILABLE : AvailabilityResult.NOT_ENOUGH, null, null);
    }

    public static AvailabilityResponse unknown(String sku, int quantity, UnknownReason reason, String detail) {
        return new AvailabilityResponse(sku, quantity, AvailabilityResult.UNKNOWN, reason, detail);
    }
}
