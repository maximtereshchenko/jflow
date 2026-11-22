package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity implements SetActivity {

    private final ObjectMapper objectMapper;
    private final Expressions expressions;

    DefaultSetActivity(ObjectMapper objectMapper, Expressions expressions) {
        this.objectMapper = objectMapper;
        this.expressions = expressions;
    }

    @Override
    public JsonNode execute(
        SetTask setTask,
        ExpressionVariables expressionVariables
    ) {
        return expressions.evaluated(
            objectMapper.valueToTree(
                setTask
                    .getSet()
                    .getSetTaskConfiguration()
                    .getAdditionalProperties()
            ),
            expressionVariables
        );
    }
}
