package ru.redmopag.trading.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OilDepotProcessor implements PriceProcessor {

    private static final Logger log = LoggerFactory.getLogger("oil_depot");

    @Override
    public void onPrice(double price) {
        log.info("Обновлена отпускная цена: {} $/барр", fmt(price));
    }
}
