package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity
    extends StandaloneActivity<SetTask>
    implements SetActivity
{

    private final SmartExpressions smartExpressions;

    DefaultSetActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper
    ) {
        super(smartExpressions, objectMapper);
        this.smartExpressions = smartExpressions;
    }

    @Override
    JsonNode output(
        SetTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return smartExpressions.evaluated(
            taskDefinition.getSet().get(),
            input,
            expressionScope
        );
    }
}
