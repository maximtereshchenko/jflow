package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.WorkflowFormat;
import io.temporal.activity.ActivityOptions;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.common.SimplePlugin;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import io.temporal.worker.WorkflowImplementationOptions;
import java.time.Duration;

final class JFlowPlugin extends SimplePlugin {

    JFlowPlugin(SpecificationActivity openWorkflowSpecificationActivity) {
        var objectMapper = WorkflowFormat.JSON.mapper();
        var startToCloseTimeout = Duration.ofDays(365);
        var expressions = new Expressions();
        super(
            SimplePlugin.newBuilder("jflow-plugin")
                .initializeWorker((_, worker) ->
                    worker.registerWorkflowImplementationTypes(
                        WorkflowImplementationOptions.newBuilder()
                            .setDefaultActivityOptions(
                                ActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(startToCloseTimeout)
                                    .build()
                            )
                            .setDefaultLocalActivityOptions(
                                LocalActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(startToCloseTimeout)
                                    .build()
                            )
                            .build(),
                        SpecificationWorkflow.class
                    )
                )
                .registerActivitiesImplementations(
                    openWorkflowSpecificationActivity,
                    new DefaultSetActivity(objectMapper, expressions),
                    new DefaultExpressionsActivity(expressions)
                )
                .customizeDataConverter(_ ->
                    DefaultDataConverter.newDefaultInstance().withPayloadConverterOverrides(
                        new JacksonJsonPayloadConverter(objectMapper)
                    )
                )
        );
    }
}
