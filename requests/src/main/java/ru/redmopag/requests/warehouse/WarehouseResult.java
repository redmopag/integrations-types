package ru.redmopag.requests.warehouse;

public sealed interface WarehouseResult {

    /** Склад жив и ответил: available = true - запчастей достаточно, false - не хватает. */
    record Available(boolean available) implements WarehouseResult {
    }

    /** 404 от склада: артикул неизвестен. Тоже определённый ответ, повторы не нужны. */
    record UnknownSku() implements WarehouseResult {
    }
}
