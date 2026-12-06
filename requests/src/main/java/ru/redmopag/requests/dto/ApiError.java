package ru.redmopag.requests.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(ErrorCode error, String sku, String number) {
}
