package ru.redmopag.requests.warehouse;

import ru.redmopag.requests.dto.UnknownReason;

/** Наличие выяснить не удалось; причина определяет, имеет ли смысл повтор. */
public class WarehouseCallException extends RuntimeException {

    private final UnknownReason reason;

    public WarehouseCallException(UnknownReason reason, String detail) {
        super(detail);
        this.reason = reason;
    }

    public UnknownReason reason() {
        return reason;
    }
}
