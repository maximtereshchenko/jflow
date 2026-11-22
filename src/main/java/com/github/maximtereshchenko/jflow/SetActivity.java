package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.SetTask;
import io.temporal.activity.ActivityInterface;
import java.util.Map;

@ActivityInterface
public interface SetActivity {
    Map<String, Object> execute(SetTask setTask, Map<String, Object> input);
}
