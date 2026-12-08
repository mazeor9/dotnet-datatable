'use strict';

/**
 * Backwards-compatible helpers (2.x) built on top of the new expression engine.
 * New code should use {@link DataExpression} directly.
 */
const { DataExpression } = require('../expression/DataExpression');

function compileExpression(expression) {
    if (typeof expression !== 'string') {
        throw new Error('Expression must be a string');
    }
    const compiled = new DataExpression(expression);
    return function evaluate(_rowProxy, dataRow, table, version) {
        return compiled.evaluate({ row: dataRow, table, version });
    };
}

function compilePredicate(expression) {
    const compiled = new DataExpression(expression);
    return function predicate(_rowProxy, dataRow, table) {
        return compiled.test({ row: dataRow, table });
    };
}

module.exports = {
    compileExpression,
    compilePredicate
};
