package ru.redmopag.overhaul;

import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;

enum Tariff {
    DRILLING(100_000, 40_000, 14, 6),
    ELECTRICAL(20_000, 10_000, 4, 3),
    LOGISTICS(12_000, 7_000, 3, 2);

    private final double baseCost;
    private final double costSpread;
    private final int baseDays;
    private final int daysSpread;

    Tariff(double baseCost, double costSpread, int baseDays, int daysSpread) {
        this.baseCost = baseCost;
        this.costSpread = costSpread;
        this.baseDays = baseDays;
        this.daysSpread = daysSpread;
    }

    static Tariff forWorkType(String workType) {
        try {
            return valueOf(workType.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Неизвестный вид работы: " + workType);
        }
    }

    double randomCost() {
        double cost = baseCost + ThreadLocalRandom.current().nextDouble(-costSpread, costSpread);
        return Math.round(cost * 100) / 100.0;
    }

    int randomDays() {
        return baseDays + ThreadLocalRandom.current().nextInt(-daysSpread, daysSpread + 1);
    }
}
