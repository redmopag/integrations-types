package ru.redmopag.overhaul.config;

public final class Topology {

    public static final String REQUESTS = "overhaul.requests";
    public static final String WORK_EXCHANGE = "overhaul.work";
    public static final String REPLIES = "overhaul.replies";
    public static final String ESTIMATES = "overhaul.estimates";
    public static final String DLX = "overhaul.dlx";

    private static final String DLQ_PREFIX = "overhaul.dlq.";

    private Topology() {
    }

    public static String workQueue(String workType) {
        return WORK_EXCHANGE + "." + workType;
    }

    public static String dlq(String workType) {
        return DLQ_PREFIX + workType;
    }
}
