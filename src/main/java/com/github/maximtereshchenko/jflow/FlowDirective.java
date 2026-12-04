package com.github.maximtereshchenko.jflow;

sealed interface FlowDirective permits FlowCommand, TaskNameDirective {}
