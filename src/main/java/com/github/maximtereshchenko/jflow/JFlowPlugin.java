package com.github.maximtereshchenko.jflow;

import io.temporal.common.SimplePlugin;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;

final class JFlowPlugin extends SimplePlugin {

    JFlowPlugin(WorkflowDefinitionActivity workflowDefinitionActivity) {
        super(
            SimplePlugin.newBuilder("jflow-plugin")
                .registerWorkflowImplementationTypes(
                    SpecificationWorkflow.class,
                    DefaultDoWorkflow.class,
                    DefaultForWorkflow.class
                )
                .registerActivitiesImplementations(
                    workflowDefinitionActivity,
                    Dependencies.INSTANCE.expressionsActivity,
                    Dependencies.INSTANCE.setActivity
                )
                .customizeDataConverter(_ ->
                    DefaultDataConverter.newDefaultInstance().withPayloadConverterOverrides(
                        new JacksonJsonPayloadConverter(
                            Dependencies.INSTANCE.objectMapper
                        )
                    )
                )
        );
    }
}
