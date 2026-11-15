package ru.redmopag.overhaul.dto;

import java.util.List;

public record WorkQuote(
        String requestId,
        String well,
        String workType,
        List<String> works,
        int sequenceNumber,
        int sequenceSize,
        double costUsd,
        int days) {
}
