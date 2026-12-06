package ru.redmopag.requests.dto;

public record WarehouseAvailability(String sku, int quantity, boolean available) {
}
