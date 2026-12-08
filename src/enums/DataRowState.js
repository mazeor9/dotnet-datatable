'use strict';

/**
 * DataRowState (System.Data.DataRowState).
 *
 * Values are strings for readable debugging / JSON output. Both the historical
 * UPPERCASE keys and the .NET PascalCase keys are available:
 * `DataRowState.ADDED === DataRowState.Added === 'ADDED'`.
 */
const DataRowState = {
    DETACHED: 'DETACHED',
    UNCHANGED: 'UNCHANGED',
    ADDED: 'ADDED',
    DELETED: 'DELETED',
    MODIFIED: 'MODIFIED'
};

Object.defineProperties(DataRowState, {
    Detached: { value: 'DETACHED', enumerable: false },
    Unchanged: { value: 'UNCHANGED', enumerable: false },
    Added: { value: 'ADDED', enumerable: false },
    Deleted: { value: 'DELETED', enumerable: false },
    Modified: { value: 'MODIFIED', enumerable: false },
    isChanged: {
        enumerable: false,
        value(state) {
            return state === DataRowState.ADDED || state === DataRowState.MODIFIED || state === DataRowState.DELETED;
        }
    },
    isUnchanged: {
        enumerable: false,
        value(state) {
            return state === DataRowState.UNCHANGED;
        }
    },
    isDetached: {
        enumerable: false,
        value(state) {
            return state === DataRowState.DETACHED;
        }
    },
    /**
     * Normalizes 'added', 'Added', 'ADDED' (or a DataRowState value) to the canonical value.
     * @returns {string|null}
     */
    normalize: {
        enumerable: false,
        value(state, fallback = null) {
            if (state === null || state === undefined || state === '') {
                return fallback;
            }
            const upper = String(state).trim().toUpperCase();
            return Object.prototype.hasOwnProperty.call(DataRowState, upper) ? DataRowState[upper] : fallback;
        }
    }
});

module.exports = Object.freeze(DataRowState);
