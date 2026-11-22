package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SetTask;
import java.io.IOException;

final class DefaultSetActivity implements SetActivity {

    private final ObjectMapper objectMapper;

    DefaultSetActivity(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public State execute(SetTask setTask, State state) throws IOException {
        return state.merge(
            objectMapper,
            new State(
                setTask
                    .getSet()
                    .getSetTaskConfiguration()
                    .getAdditionalProperties()
            )
        );
    }
}
