'use strict';

const PropertyCollection = require('../core/PropertyCollection');

/**
 * Base class of every constraint (System.Data.Constraint).
 */
class Constraint {
    constructor(name) {
        this._constraintName = name ? String(name) : '';
        this._table = null;
        this.extendedProperties = new PropertyCollection();
    }

    get constraintName() {
        return this._constraintName;
    }

    set constraintName(value) {
        const name = value ? String(value) : '';
        if (name === this._constraintName) {
            return;
        }
        if (this._table) {
            this._table.constraints._assertNameAvailable(name, this);
        }
        this._constraintName = name;
    }

    get table() {
        return this._table;
    }

    /** Called by ConstraintCollection when the constraint is added. */
    _attach(table) {
        this._table = table;
    }

    /** Called by ConstraintCollection when the constraint is removed. */
    _detach() {
        this._table = null;
    }

    /** Validates a candidate record for `row`; throws on violation. */
    _validateRecord(_row, _record) {}

    /** Returns rows violating the constraint (used when constraints are (re)enabled). */
    _findViolations() {
        return [];
    }

    toString() {
        return this._constraintName;
    }
}

module.exports = Constraint;
