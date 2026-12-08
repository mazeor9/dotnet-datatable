'use strict';

const EventEmitter = require('../core/EventEmitter');
const Constraint = require('../constraints/Constraint');
const UniqueConstraint = require('../constraints/UniqueConstraint');
const ForeignKeyConstraint = require('../constraints/ForeignKeyConstraint');
const CheckConstraint = require('../constraints/CheckConstraint');
const { createIndexer } = require('../core/indexer');
const { CollectionChangeAction } = require('../enums');
const { DuplicateNameError, SchemaMismatchError } = require('../errors');

/**
 * ConstraintCollection (System.Data.ConstraintCollection) — `table.constraints`.
 *
 *   constraints.add(constraint)
 *   constraints.add(name, column | columns, isPrimaryKey)            // UniqueConstraint
 *   constraints.add(name, parentColumn(s), childColumn(s))           // ForeignKeyConstraint
 */
class ConstraintCollection extends EventEmitter {
    constructor(table) {
        super();
        this._table = table;
        this._list = [];
        this._nameCounter = 0;
        return createIndexer(this, (target, index) => target._list[index]);
    }

    add(constraintOrName, columns, third) {
        let constraint = constraintOrName;
        if (!(constraintOrName instanceof Constraint)) {
            const isColumnLike = (value) => value && (typeof value === 'object') && !Array.isArray(value) && value.table !== undefined;
            const looksLikeFk = third !== undefined && typeof third !== 'boolean' && (isColumnLike(third) || Array.isArray(third));
            if (looksLikeFk) {
                constraint = new ForeignKeyConstraint(constraintOrName, columns, third);
            } else if (typeof columns === 'function' || (typeof columns === 'string' && third === undefined && /[<>=]|\bAND\b|\bOR\b/i.test(columns))) {
                constraint = new CheckConstraint(constraintOrName, columns);
            } else {
                const resolved = (Array.isArray(columns) ? columns : [columns]).map(column => (typeof column === 'string' ? this._table.columns.get(column) : column));
                constraint = new UniqueConstraint(constraintOrName, resolved, third === true);
            }
        }
        this._addConstraint(constraint);
        return constraint;
    }

    addRange(constraints) {
        for (const constraint of constraints || []) {
            this.add(constraint);
        }
    }

    _addConstraint(constraint) {
        if (constraint._table) {
            throw new SchemaMismatchError(`Constraint '${constraint.constraintName}' already belongs to ${constraint._table === this._table ? 'this' : 'another'} DataTable.`);
        }
        if (constraint instanceof UniqueConstraint) {
            const duplicate = this._list.find(existing => existing instanceof UniqueConstraint && existing.equals(constraint));
            if (duplicate) {
                if (constraint.isPrimaryKey && !duplicate.isPrimaryKey) {
                    // Promote the existing constraint instead of creating a twin.
                    this._removeInternal(duplicate);
                } else {
                    throw new SchemaMismatchError(`A UniqueConstraint on the same columns already exists ('${duplicate.constraintName}').`);
                }
            }
            if (constraint.isPrimaryKey) {
                const existingPk = this._primaryKey();
                if (existingPk) {
                    this._removeInternal(existingPk);
                }
            }
        }
        if (!constraint.constraintName) {
            constraint._constraintName = this._nextName();
        } else {
            this._assertNameAvailable(constraint.constraintName, constraint);
        }
        constraint._attach(this._table);
        this._list.push(constraint);
        if (constraint instanceof UniqueConstraint && constraint.isPrimaryKey) {
            for (const column of constraint.columns) {
                column._allowNull = false;
            }
        }
        this._table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Add, element: constraint });
    }

    _nextName() {
        let name;
        do {
            this._nameCounter += 1;
            name = `Constraint${this._nameCounter}`;
        } while (this.contains(name));
        return name;
    }

    _assertNameAvailable(name, self) {
        const existing = this._list.find(item => item !== self && item.constraintName.toLowerCase() === String(name).toLowerCase());
        if (existing) {
            throw new DuplicateNameError(`A Constraint named '${name}' already belongs to this DataTable.`);
        }
    }

    /** Returns false when the constraint is required by a relation or a foreign key. */
    canRemove(constraintOrName) {
        const constraint = this._resolve(constraintOrName);
        if (!constraint) return false;
        try {
            this._assertCanRemove(constraint);
            return true;
        } catch (_) {
            return false;
        }
    }

    _assertCanRemove(constraint) {
        if (constraint instanceof UniqueConstraint) {
            for (const fk of this._table._referencingForeignKeys) {
                const fkUnique = this._findUnique(fk.relatedColumns);
                if (fkUnique === constraint) {
                    throw new SchemaMismatchError(`Cannot remove unique constraint '${constraint.constraintName}'. Remove foreign key constraint '${fk.constraintName}' first.`);
                }
            }
            for (const relation of this._table.childRelations) {
                if (relation._parentKeyConstraint === constraint) {
                    throw new SchemaMismatchError(`Cannot remove unique constraint '${constraint.constraintName}' because it is used by relation '${relation.relationName}'.`);
                }
            }
        }
        if (constraint instanceof ForeignKeyConstraint && constraint._relation && constraint._relation.dataSet) {
            throw new SchemaMismatchError(`Cannot remove constraint '${constraint.constraintName}' because it is used by relation '${constraint._relation.relationName}'. Remove the relation first.`);
        }
    }

    remove(constraintOrName) {
        const constraint = this._resolve(constraintOrName);
        if (!constraint) {
            throw new SchemaMismatchError(`Cannot remove a constraint that doesn't belong to this table.`);
        }
        this._assertCanRemove(constraint);
        this._removeInternal(constraint);
    }

    _removeInternal(constraint) {
        const index = this._list.indexOf(constraint);
        if (index === -1) return;
        this._list.splice(index, 1);
        constraint._detach();
        if (constraint._relation) {
            if (constraint._relation._childKeyConstraint === constraint) constraint._relation._childKeyConstraint = null;
            constraint._relation = null;
        }
        this._table._notifyChanged();
        this.emit('collectionChanged', { action: CollectionChangeAction.Remove, element: constraint });
    }

    removeAt(index) {
        const constraint = this._list[index];
        if (constraint) this.remove(constraint);
    }

    clear() {
        for (const constraint of [...this._list].reverse()) {
            if (constraint instanceof ForeignKeyConstraint) this.remove(constraint);
        }
        for (const constraint of [...this._list].reverse()) {
            this.remove(constraint);
        }
    }

    _resolve(constraintOrName) {
        if (constraintOrName instanceof Constraint) {
            return this._list.includes(constraintOrName) ? constraintOrName : null;
        }
        if (typeof constraintOrName === 'number') {
            return this._list[constraintOrName] || null;
        }
        const name = String(constraintOrName).toLowerCase();
        return this._list.find(item => item.constraintName.toLowerCase() === name) || null;
    }

    get(nameOrIndex) {
        return this._resolve(nameOrIndex);
    }

    item(nameOrIndex) {
        return this.get(nameOrIndex);
    }

    contains(name) {
        return this._resolve(name) !== null;
    }

    indexOf(constraintOrName) {
        const constraint = this._resolve(constraintOrName);
        return constraint ? this._list.indexOf(constraint) : -1;
    }

    get count() {
        return this._list.length;
    }

    get length() {
        return this._list.length;
    }

    toArray() {
        return [...this._list];
    }

    // ---- internal helpers ----------------------------------------------------

    _uniques() {
        return this._list.filter(item => item instanceof UniqueConstraint);
    }

    _foreignKeys() {
        return this._list.filter(item => item instanceof ForeignKeyConstraint);
    }

    _checks() {
        return this._list.filter(item => item instanceof CheckConstraint);
    }

    _primaryKey() {
        return this._list.find(item => item instanceof UniqueConstraint && item.isPrimaryKey) || null;
    }

    _findUnique(columns) {
        const set = new Set(columns);
        return this._list.find(item => item instanceof UniqueConstraint
            && item._columns
            && item._columns.length === set.size
            && item._columns.every(column => set.has(column))) || null;
    }

    _findSingleColumnUnique(column) {
        return this._list.find(item => item instanceof UniqueConstraint && item._columns && item._columns.length === 1 && item._columns[0] === column) || null;
    }

    _hasSingleColumnUnique(column) {
        return this._findSingleColumnUnique(column) !== null;
    }

    *[Symbol.iterator]() {
        yield* this._list;
    }
}

module.exports = ConstraintCollection;
