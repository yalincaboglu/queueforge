package com.queueforge.api.job;

import java.util.List;

public record JobPage(List<JobSummary> items, int page, int size, boolean hasNext) {
}
