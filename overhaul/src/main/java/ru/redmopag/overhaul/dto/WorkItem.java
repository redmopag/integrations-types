package ru.redmopag.overhaul.dto;

import java.util.List;

public record WorkItem(
        String requestId,
        String well,
        String workType,
        List<String> works, // без works агрегатор не смог бы назвать отсутствующие виды работ в частичной смете
        int sequenceNumber,
        int sequenceSize) {
}
