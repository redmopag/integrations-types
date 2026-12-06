package ru.redmopag.requests.store;

import ru.redmopag.requests.dto.RequestItem;
import ru.redmopag.requests.dto.RequestOrder;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class RequestStore {

    private final Map<String, RequestOrder> orders = new ConcurrentHashMap<>();

    public RequestStore() {
        RequestOrder order = new RequestOrder("427", "W-101", "OPEN",
                Instant.now().truncatedTo(ChronoUnit.SECONDS).toString(),
                List.of(new RequestItem("P-42", 3), new RequestItem("P-17", 1)));
        orders.put(order.number(), order);
    }

    public RequestOrder find(String number) {
        return orders.get(number);
    }
}
