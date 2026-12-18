package com.github.maximtereshchenko.jflow.specifications;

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
        var executionResults = promises.stream().map(Promise::get).toList();
        return new ExecutionResult(
            context,
            objectMapper.valueToTree(
                executionResults.stream().map(ExecutionResult::output).toList()
            ),
            executionResults
                .stream()
                .map(ExecutionResult::flowDirective)
                .filter(flowDirective -> flowDirective == FlowCommand.END)
                .findAny()
                .orElse(FlowCommand.CONTINUE)
        );
    }
}
