'use strict';

/**
 * Global, monotonically increasing change counter. Every mutation of any table bumps
 * it; caches that may depend on several tables (DataView with relational filters,
 * table-wide aggregates) use it as their invalidation key.
 */
let counter = 0;

module.exports = {
    bump() {
        counter += 1;
        return counter;
    },
    get value() {
        return counter;
    }
};
