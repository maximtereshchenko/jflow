package com.github.maximtereshchenko.jflow.specifications;

final class FlowDirectives {

    FlowDirective flowDirective(io.serverlessworkflow.api.types.FlowDirective original) {
        if (original == null) {
            return FlowCommand.CONTINUE;
        }
        var taskName = original.getString();
        if (taskName != null) {
            return new TaskNameDirective(taskName);
        }
        return switch (original.getFlowDirectiveEnum()) {
            case CONTINUE -> FlowCommand.CONTINUE;
            case EXIT -> FlowCommand.EXIT;
            case END -> FlowCommand.END;
        };
    }

    FlowDirective propagated(
        FlowDirective original,
        io.serverlessworkflow.api.types.FlowDirective flowDirectiveDefinition
    ) {
        if (original != FlowCommand.CONTINUE) {
            return original;
        }
        return flowDirective(flowDirectiveDefinition);
    }
}
