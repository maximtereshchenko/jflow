package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.Promise;
import java.util.List;

final class ArrayAggregationPolicy implements AggregationPolicy {

    private final ObjectMapper objectMapper;

    ArrayAggregationPolicy(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public ExecutionResult output(
        CancellationScope cancellationScope,
        List<Promise<ExecutionResult>> promises,
        JsonNode context
    ) {
        return new ExecutionResult(
            context,
            objectMapper.valueToTree(
                promises
                    .stream()
                    .map(Promise::get)
                    .map(ExecutionResult::output)
                    .toList()
            )
        );
    }
}
