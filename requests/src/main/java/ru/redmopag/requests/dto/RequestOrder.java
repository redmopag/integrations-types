package ru.redmopag.requests.dto;

import java.util.List;

public record RequestOrder(String number, String well, String status, String createdAt,
                           List<RequestItem> items) {
}
