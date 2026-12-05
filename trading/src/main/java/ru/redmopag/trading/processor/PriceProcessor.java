package ru.redmopag.trading.processor;

public interface PriceProcessor {

    void onPrice(double price);

    static PriceProcessor forDept(String dept) {
        return switch (dept) {
            case "accounting" -> new AccountingProcessor();
            case "oil_depot" -> new OilDepotProcessor();
            case "analytics" -> new AnalyticsProcessor();
            // неизвестный отдел - ошибка конфигурации: падаем сразу, а не молча логируем
            default -> throw new IllegalArgumentException("Неизвестный отдел: " + dept);
        };
    }

    default String fmt(double value) {
        return String.format("%.2f", value);
    }
}
