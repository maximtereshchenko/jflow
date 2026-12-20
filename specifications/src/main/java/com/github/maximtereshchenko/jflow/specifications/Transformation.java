package com.github.maximtereshchenko.jflow.specifications;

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
        ReferencedDescriptor referencedDescriptor,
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
                referencedDescriptor,
                as.get(),
                transformedOutput,
                expressionScope
            )
        );
    }

    JsonNode transformed(
        ReferencedDescriptor referencedDescriptor,
        Input inputDefinition,
        ExpressionScope expressionScope
    ) {
        if (inputDefinition == null) {
            return referencedDescriptor.input();
        }
        var from = inputDefinition.getFrom();
        if (from == null) {
            return referencedDescriptor.input();
        }
        return smartExpressions.evaluated(
            referencedDescriptor,
            from.get(),
            referencedDescriptor.input(),
            expressionScope
        );
    }

    JsonNode transformed(
        ReferencedDescriptor referencedDescriptor,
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
        return smartExpressions.evaluated(referencedDescriptor, as.get(), output, expressionScope);
    }
}
