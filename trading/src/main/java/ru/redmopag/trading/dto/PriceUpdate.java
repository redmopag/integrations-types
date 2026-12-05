package ru.redmopag.trading.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public record PriceUpdate(long id, String grade, @JsonProperty("price_usd") double priceUsd) {
}
