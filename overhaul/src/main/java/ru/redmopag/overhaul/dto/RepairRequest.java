package ru.redmopag.overhaul.dto;

import java.util.List;

public record RepairRequest(
        String requestId,
        String well,
        List<String> works) {
}
