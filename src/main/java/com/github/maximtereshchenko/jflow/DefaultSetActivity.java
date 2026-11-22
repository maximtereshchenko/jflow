package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity implements SetActivity {

    @Override
    public State execute(SetTask setTask, State state) {
        return new State(
            state.context(),
            setTask.getSet().getSetTaskConfiguration().getAdditionalProperties()
        );
    }
}
