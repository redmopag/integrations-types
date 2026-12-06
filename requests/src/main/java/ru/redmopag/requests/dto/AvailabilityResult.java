package ru.redmopag.requests.dto;

/** Результат проверки наличия: определённый ответ склада или «наличие выяснить не удалось»*/
public enum AvailabilityResult {
    AVAILABLE,
    NOT_ENOUGH,
    UNKNOWN
}
