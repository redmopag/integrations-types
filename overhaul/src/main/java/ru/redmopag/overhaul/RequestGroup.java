package ru.redmopag.overhaul;

import ru.redmopag.overhaul.dto.Estimate;
import ru.redmopag.overhaul.dto.EstimateItem;
import ru.redmopag.overhaul.dto.WorkQuote;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// расчёты одной заявки; синхронизация обязательна - группу одновременно трогают
// поток потребителя и поток фоновой проверки тайм-аутов
final class RequestGroup {

    private static final long TIMEOUT_MS = 60_000L;

    private final String requestId;
    private final String well;
    private final List<String> works;
    private final long deadline;
    private final Map<String, WorkQuote> quotes = new HashMap<>();
    private final List<Long> tags = new ArrayList<>();

    RequestGroup(WorkQuote first) {
        this.requestId = first.requestId();
        this.well = first.well();
        this.works = first.works();
        this.deadline = System.currentTimeMillis() + TIMEOUT_MS;
    }

    String requestId() {
        return requestId;
    }

    // повторная доставка расчёта (at-least-once) не должна закрывать группу раньше времени
    synchronized boolean add(WorkQuote quote, long tag) {
        quotes.putIfAbsent(quote.workType(), quote);
        tags.add(tag);
        return quotes.keySet().containsAll(works);
    }

    boolean expired(long now) {
        return now > deadline; // final-поле: видимость гарантируется моделью памяти
    }

    synchronized List<Long> tags() {
        return List.copyOf(tags);
    }

    synchronized Estimate toEstimate() {
        List<EstimateItem> items = new ArrayList<>();
        double totalCost = 0;
        int totalDays = 0;
        for (String work : works) {
            WorkQuote quote = quotes.get(work);
            if (quote != null) {
                items.add(new EstimateItem(work, quote.costUsd(), quote.days(), true));
                totalCost += quote.costUsd();
                totalDays += quote.days();
            } else {
                items.add(new EstimateItem(work, null, null, false));
            }
        }
        return new Estimate(requestId, well, quotes.keySet().containsAll(works),
                items, Math.round(totalCost * 100) / 100.0, totalDays);
    }
}
