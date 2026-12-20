package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;

public record ExecutionResult(JsonNode context, JsonNode output, FlowDirective flowDirective) {
    ExecutionResult withContinuePreferred(FlowDirective flowDirective) {
        return new ExecutionResult(context, output, highestPriority(flowDirective, 0, 1));
    }

    ExecutionResult withExitPreferred(FlowDirective flowDirective) {
        return new ExecutionResult(context, output, highestPriority(flowDirective, 1, 0));
    }

    private FlowDirective highestPriority(
        FlowDirective flowDirective,
        int exitValue,
        int continueValue
    ) {
        if (
            priority(this.flowDirective, exitValue, continueValue) >=
            priority(flowDirective, exitValue, continueValue)
        ) {
            return this.flowDirective;
        }
        return flowDirective;
    }

    private int priority(FlowDirective flowDirective, int exitValue, int continueValue) {
        return switch (flowDirective) {
            case FlowCommand.EXIT -> exitValue;
            case FlowCommand.CONTINUE -> continueValue;
            case TaskNameDirective _ -> 2;
            case FlowCommand.END -> 3;
        };
    }
}
