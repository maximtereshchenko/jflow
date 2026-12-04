package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import java.net.URI;

record ErrorDescriptor(
    URI type,
    int status,
    JsonPointer instance,
    String title,
    String detail
) {}
