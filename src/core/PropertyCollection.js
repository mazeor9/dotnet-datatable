'use strict';

/**
 * PropertyCollection (System.Data.PropertyCollection) — the ExtendedProperties bag of
 * DataSet, DataTable, DataColumn, DataRelation and Constraint. It is a Map with a few
 * conveniences (plain-object import/export).
 */
class PropertyCollection extends Map {
    constructor(entries) {
        super();
        if (entries) {
            this.assign(entries);
        }
    }

    assign(entries) {
        if (!entries) {
            return this;
        }
        const iterable = entries instanceof Map || Array.isArray(entries)
            ? entries
            : Object.entries(entries);
        for (const [key, value] of iterable) {
            this.set(key, value);
        }
        return this;
    }

    add(key, value) {
        return this.set(key, value);
    }

    get count() {
        return this.size;
    }

    containsKey(key) {
        return this.has(key);
    }

    remove(key) {
        return this.delete(key);
    }

    clone() {
        return new PropertyCollection(this);
    }

    toObject() {
        const output = {};
        for (const [key, value] of this) {
            output[String(key)] = value;
        }
        return output;
    }

    toJSON() {
        return this.toObject();
    }
}

module.exports = PropertyCollection;
