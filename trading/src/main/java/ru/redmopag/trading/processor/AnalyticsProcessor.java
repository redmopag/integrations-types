package ru.redmopag.trading.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AnalyticsProcessor implements PriceProcessor {

    private static final Logger log = LoggerFactory.getLogger("analytics");

    // поле трогает только поток потребителя канала: вызовы onPrice строго последовательны
    // (один потребитель на очередь + prefetch = 1), поэтому синхронизация не нужна
    private double lastPrice = Double.NaN;

    @Override
    public void onPrice(double price) {
        String delta = Double.isNaN(lastPrice)
                ? ""
                : " (изменение " + String.format("%+.2f", price - lastPrice) + ")";
        log.info("Новая точка в ряду цен: {}{}", fmt(price), delta);
        lastPrice = price;
    }
}
