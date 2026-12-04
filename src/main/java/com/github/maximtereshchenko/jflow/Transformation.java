package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Export;
import io.serverlessworkflow.api.types.Input;
import io.serverlessworkflow.api.types.Output;
import java.util.Optional;

final class Transformation {

    private final SmartExpressions smartExpressions;

    Transformation(SmartExpressions smartExpressions) {
        this.smartExpressions = smartExpressions;
    }

    Optional<JsonNode> transformed(
        JsonPointer jsonPointer,
        Export export,
        JsonNode transformedOutput,
        ExpressionScope expressionScope
    ) {
        if (export == null) {
            return Optional.empty();
        }
        var as = export.getAs();
        if (as == null) {
            return Optional.empty();
        }
        return Optional.of(
            smartExpressions.evaluated(
                jsonPointer.appendProperty("as"),
                as.get(),
                transformedOutput,
                expressionScope
            )
        );
    }

    JsonNode transformed(
        JsonPointer jsonPointer,
        Input inputDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (inputDefinition == null) {
            return input;
        }
        var from = inputDefinition.getFrom();
        if (from == null) {
            return input;
        }
        return smartExpressions.evaluated(
            jsonPointer.appendProperty("from"),
            from.get(),
            input,
            expressionScope
        );
    }

    JsonNode transformed(
        JsonPointer jsonPointer,
        Output outputDefinition,
        JsonNode output,
        ExpressionScope expressionScope
    ) {
        if (outputDefinition == null) {
            return output;
        }
        var as = outputDefinition.getAs();
        if (as == null) {
            return output;
        }
        return smartExpressions.evaluated(
            jsonPointer.appendProperty("as"),
            as.get(),
            output,
            expressionScope
        );
    }
}
