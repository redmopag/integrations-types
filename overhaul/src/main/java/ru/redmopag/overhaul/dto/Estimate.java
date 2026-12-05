package ru.redmopag.overhaul.dto;

import java.util.List;

public record Estimate(
        String requestId,
        String well,
        boolean complete,
        List<EstimateItem> items,
        double totalCostUsd,
        int totalDays) {
}
