package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.Workflow;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface SpecificationActivity {
    Workflow specification(String namespace, String name, String version);
}
