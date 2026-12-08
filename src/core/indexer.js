'use strict';

/**
 * Wraps a collection in a Proxy so it can be indexed like an array
 * (`table.rows[0]`, `table.columns[1]`, `dataSet.tables[0]`) while keeping its
 * methods. Only canonical non-negative integer keys are intercepted.
 */
function createIndexer(collection, getItem) {
    return new Proxy(collection, {
        get(target, prop, receiver) {
            if (typeof prop === 'string' && isIndex(prop)) {
                return getItem(target, Number(prop));
            }
            return Reflect.get(target, prop, receiver);
        },
        has(target, prop) {
            if (typeof prop === 'string' && isIndex(prop)) {
                return getItem(target, Number(prop)) !== undefined;
            }
            return Reflect.has(target, prop);
        }
    });
}

function isIndex(prop) {
    if (prop.length === 0 || prop.length > 15) return false;
    const code = prop.charCodeAt(0);
    if (code < 48 || code > 57) return false;
    return String(Number(prop) >>> 0) === prop || /^(0|[1-9]\d*)$/.test(prop);
}

module.exports = { createIndexer };
