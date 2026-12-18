package com.github.maximtereshchenko.jflow.specifications;

sealed interface FlowDirective permits FlowCommand, TaskNameDirective {}
