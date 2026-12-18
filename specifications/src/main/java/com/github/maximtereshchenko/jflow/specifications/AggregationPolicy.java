package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.Promise;
import java.util.List;

interface AggregationPolicy {
    ExecutionResult output(
        CancellationScope cancellationScope,
        List<Promise<ExecutionResult>> promises,
        JsonNode context
    );
}
