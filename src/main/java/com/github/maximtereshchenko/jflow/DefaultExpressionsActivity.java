package com.github.maximtereshchenko.jflow;

final class DefaultExpressionsActivity implements ExpressionsActivity {

    private final Expressions expressions;

    DefaultExpressionsActivity(Expressions expressions) {
        this.expressions = expressions;
    }

    @Override
    public Expressions expressions() {
        return expressions;
    }
}
