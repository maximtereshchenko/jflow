package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.SetTask;
import java.util.Map;

final class DefaultSetActivity implements SetActivity {

    @Override
    public Map<String, Object> execute(
        SetTask setTask,
        Map<String, Object> input
    ) {
        return setTask
            .getSet()
            .getSetTaskConfiguration()
            .getAdditionalProperties();
    }
}
