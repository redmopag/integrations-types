package ru.redmopag.trading.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AccountingProcessor implements PriceProcessor {

    private static final Logger log = LoggerFactory.getLogger("accounting");
    private static final double USD_RUB = 92.5;

    @Override
    public void onPrice(double price) {
        log.info("Пересчёт себестоимости: {} $/барр = {} руб/барр", fmt(price), fmt(price * USD_RUB));
    }
}
