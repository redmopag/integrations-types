package ru.redmopag.overhaul.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

public record EstimateItem(
        String workType,
        @JsonInclude(JsonInclude.Include.NON_NULL) Double costUsd,
        @JsonInclude(JsonInclude.Include.NON_NULL) Integer days,
        boolean received) {
}
