package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.SetTask;
import io.temporal.activity.ActivityInterface;
import java.io.IOException;

@ActivityInterface
public interface SetActivity {
    State execute(SetTask setTask, State state) throws IOException;
}
