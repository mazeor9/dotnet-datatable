'use strict';

const DataTypes = require('./core/DataTypes');
const PropertyCollection = require('./core/PropertyCollection');
const { DataExpression } = require('./expression/DataExpression');
const { DebugTableSerializer, NodeInspectFormatter } = require('./debug');
const { MappingType, DataSetDateTime } = require('./enums');
const {
    EvaluateError,
    NoNullAllowedError,
    SchemaMismatchError,
    ConstraintViolationError
} = require('./errors');

/**
 * DataColumn (System.Data.DataColumn).
 *
 * @example
 * new DataColumn('Id', 'System.Int32', { autoIncrement: true, autoIncrementSeed: 1 });
 * new DataColumn('Total', 'number', 'Price * Quantity');   // expression column
 */
class DataColumn {
    /**
     * @param {string} [columnName='']
     * @param {string|Function|null} [dataType=null] Canonical name, .NET name ('System.Int32') or JS constructor.
     * @param {boolean|string|object} [allowNullOrOptions] allowNull flag (2.x), expression string (.NET) or options object.
     * @param {*} [defaultValueOrMapping] defaultValue (2.x signature) or MappingType (.NET signature).
     */
    constructor(columnName = '', dataType = null, allowNullOrOptions = undefined, defaultValueOrMapping = undefined) {
        let options = {};
        if (typeof allowNullOrOptions === 'object' && allowNullOrOptions !== null) {
            options = allowNullOrOptions;
        } else if (typeof allowNullOrOptions === 'boolean') {
            options = { allowNull: allowNullOrOptions, defaultValue: defaultValueOrMapping };
        } else if (typeof allowNullOrOptions === 'string' || typeof allowNullOrOptions === 'function') {
            options = { expression: allowNullOrOptions };
            if (typeof defaultValueOrMapping === 'string') {
                options.columnMapping = defaultValueOrMapping;
            }
        }

        this._table = null;
        this._ordinal = -1;
        this._columnName = columnName === null || columnName === undefined ? '' : String(columnName);
        this._dataType = DataTypes.normalizeType(dataType ?? options.dataType ?? options.type);
        this._allowNull = options.allowDBNull ?? options.allowNull ?? true;
        this._readOnly = options.readOnly === true;
        this._unique = options.unique === true;
        this._pendingPrimaryKey = options.primaryKey === true || options.isPrimaryKey === true;
        this._maxLength = normalizeMaxLength(options.maxLength);
        this._caption = options.caption ?? null;
        this._autoIncrement = false;
        this._autoIncrementSeed = Number(options.autoIncrementSeed ?? 0);
        this._autoIncrementStep = Number(options.autoIncrementStep ?? 1);
        this._autoIncrementCurrent = this._autoIncrementSeed;
        this._columnMapping = MappingType.normalize(options.columnMapping, MappingType.Element);
        this._dateTimeMode = DataSetDateTime.normalize(options.dateTimeMode, DataSetDateTime.UnspecifiedLocal);
        this._expressionText = null;
        this._expression = null;
        this._expressionFn = null;
        this.namespace = options.namespace ?? '';
        this.prefix = options.prefix ?? '';
        this.sourceColumn = options.sourceColumn ?? null;
        this.metadata = options.metadata ?? null;
        this.extendedProperties = new PropertyCollection(options.extendedProperties);

        this._defaultValue = null;
        this.defaultValue = options.defaultValue !== undefined ? options.defaultValue : null;

        if (options.autoIncrement === true) {
            this.autoIncrement = true;
        }
        if (options.expression !== undefined && options.expression !== null) {
            this.expression = options.expression;
        }
        if (this._pendingPrimaryKey) {
            this._allowNull = false;
        }
    }

    // ---- identity -----------------------------------------------------------

    get columnName() {
        return this._columnName;
    }

    set columnName(value) {
        const name = value === null || value === undefined ? '' : String(value);
        if (name === this._columnName) {
            return;
        }
        if (this._table) {
            this._table.columns._rename(this, name);
        } else {
            this._columnName = name;
        }
    }

    get caption() {
        return this._caption === null || this._caption === undefined || this._caption === '' ? this._columnName : this._caption;
    }

    set caption(value) {
        this._caption = value === null || value === undefined ? null : String(value);
    }

    get table() {
        return this._table;
    }

    get ordinal() {
        return this._ordinal;
    }

    set ordinal(value) {
        this.setOrdinal(value);
    }

    /** Moves the column to a new position (DataColumn.SetOrdinal). */
    setOrdinal(ordinal) {
        if (!this._table) {
            throw new SchemaMismatchError('Ordinal can only be set on a column that belongs to a DataTable.');
        }
        this._table.columns._move(this, Number(ordinal));
        return this;
    }

    // ---- type ---------------------------------------------------------------

    /** Canonical type name ('string', 'number', 'int32', 'date'...). */
    get dataType() {
        return this._dataType;
    }

    set dataType(type) {
        this._changeDataType(type, { convert: true });
    }

    /** .NET type name of the column (e.g. 'System.Int32'). */
    get dataTypeName() {
        return DataTypes.getType(this._dataType).netName;
    }

    _changeDataType(type, options = {}) {
        const normalized = DataTypes.normalizeType(type);
        if (normalized === this._dataType) {
            return;
        }
        if (this._table && options.convert !== false && !this.isComputed) {
            const rows = this._table.rows._rows;
            const name = this._columnName;
            const converted = [];
            for (const row of rows) {
                for (const record of row._records()) {
                    if (record[name] !== null && record[name] !== undefined) {
                        try {
                            converted.push([record, DataTypes.coerce(record[name], normalized, name)]);
                        } catch (error) {
                            throw new SchemaMismatchError(
                                `Cannot change DataType of column '${name}' to '${normalized}': ${error.message}`
                            );
                        }
                    }
                }
            }
            for (const [record, value] of converted) {
                record[name] = value;
            }
        }
        this._dataType = normalized;
        if (this._defaultValue !== null && typeof this._defaultValue !== 'function') {
            this._defaultValue = DataTypes.tryCoerce(this._defaultValue, normalized);
        }
        this._touch();
    }

    _coerce(value) {
        return DataTypes.coerce(value, this._dataType, this._columnName);
    }

    // ---- constraints ----------------------------------------------------------

    get allowNull() {
        return this._allowNull;
    }

    set allowNull(value) {
        const next = value !== false;
        if (next === this._allowNull) {
            return;
        }
        if (!next && this._table && this._table._shouldEnforceConstraints() && !this.isComputed) {
            for (const row of this._table.rows._rows) {
                const record = row._current;
                if (record && (record[this._columnName] === null || record[this._columnName] === undefined)) {
                    throw new NoNullAllowedError(`Column '${this._columnName}' has null values in it.`);
                }
            }
        }
        if (next && this.isPrimaryKey) {
            throw new ConstraintViolationError(`Column '${this._columnName}' is part of the primary key and cannot allow nulls.`);
        }
        this._allowNull = next;
    }

    /** .NET name of {@link allowNull}. */
    get allowDBNull() {
        return this.allowNull;
    }

    set allowDBNull(value) {
        this.allowNull = value;
    }

    get readOnly() {
        return this._readOnly || this.isComputed;
    }

    set readOnly(value) {
        if (this.isComputed && value === false) {
            throw new SchemaMismatchError(`Cannot change ReadOnly property for the expression column '${this._columnName}'.`);
        }
        this._readOnly = value === true;
    }

    get unique() {
        if (!this._table) {
            return this._unique || this._pendingPrimaryKey;
        }
        return this._table.constraints._hasSingleColumnUnique(this);
    }

    set unique(value) {
        const next = value === true;
        if (!this._table) {
            this._unique = next;
            return;
        }
        if (next === this.unique) {
            return;
        }
        if (next) {
            if (this.isComputed) {
                throw new SchemaMismatchError(`Cannot set Unique on expression column '${this._columnName}'.`);
            }
            this._table.constraints.add(new (require('./constraints/UniqueConstraint'))(this));
        } else {
            const constraint = this._table.constraints._findSingleColumnUnique(this);
            if (constraint && constraint.isPrimaryKey) {
                throw new ConstraintViolationError(`Cannot remove unique constraint of primary key column '${this._columnName}'.`);
            }
            if (constraint) {
                this._table.constraints.remove(constraint);
            }
        }
    }

    get isPrimaryKey() {
        if (!this._table) {
            return this._pendingPrimaryKey;
        }
        return this._table._primaryKeyColumns().includes(this);
    }

    get maxLength() {
        return this._maxLength;
    }

    set maxLength(value) {
        this._maxLength = normalizeMaxLength(value);
    }

    // ---- default values / auto increment -----------------------------------

    get defaultValue() {
        return this._defaultValue;
    }

    set defaultValue(value) {
        if (value === undefined || value === null || typeof value === 'function') {
            this._defaultValue = value === undefined ? null : value;
            return;
        }
        if (this._autoIncrement) {
            throw new SchemaMismatchError(`Cannot set a DefaultValue on AutoIncrement column '${this._columnName}'.`);
        }
        this._defaultValue = DataTypes.coerce(value, this._dataType, this._columnName);
    }

    get autoIncrement() {
        return this._autoIncrement;
    }

    set autoIncrement(value) {
        const next = value === true;
        if (next === this._autoIncrement) {
            return;
        }
        if (next) {
            if (this.isComputed) {
                throw new SchemaMismatchError(`Cannot set AutoIncrement on expression column '${this._columnName}'.`);
            }
            if (!DataTypes.isIntegerType(this._dataType)) {
                this._changeDataType(this._dataType === 'bigint' ? 'bigint' : 'integer', { convert: true });
            }
            this._defaultValue = null;
        }
        this._autoIncrement = next;
        this._resetAutoIncrement();
    }

    get autoIncrementSeed() {
        return this._autoIncrementSeed;
    }

    set autoIncrementSeed(value) {
        this._autoIncrementSeed = Number(value);
        this._resetAutoIncrement();
    }

    get autoIncrementStep() {
        return this._autoIncrementStep;
    }

    set autoIncrementStep(value) {
        const step = Number(value);
        if (step === 0) {
            throw new SchemaMismatchError('AutoIncrementStep must be a non-zero value.');
        }
        this._autoIncrementStep = step;
        this._resetAutoIncrement();
    }

    _resetAutoIncrement() {
        this._autoIncrementCurrent = this._autoIncrementSeed;
        if (this._autoIncrement && this._table) {
            for (const row of this._table.rows._rows) {
                const record = row._current || row._original;
                if (record) {
                    this._trackAutoIncrement(record[this._columnName]);
                }
            }
        }
    }

    _nextAutoIncrement() {
        const value = this._autoIncrementCurrent;
        this._autoIncrementCurrent += this._autoIncrementStep;
        return this._dataType === 'bigint' || this._dataType === 'uint64' ? BigInt(value) : value;
    }

    _trackAutoIncrement(value) {
        if (!this._autoIncrement || value === null || value === undefined) {
            return;
        }
        const numeric = Number(value);
        if (!Number.isFinite(numeric)) {
            return;
        }
        if (this._autoIncrementStep > 0 && numeric >= this._autoIncrementCurrent) {
            this._autoIncrementCurrent = numeric + this._autoIncrementStep;
        } else if (this._autoIncrementStep < 0 && numeric <= this._autoIncrementCurrent) {
            this._autoIncrementCurrent = numeric + this._autoIncrementStep;
        }
    }

    _createDefaultValue() {
        if (this._autoIncrement) {
            return this._nextAutoIncrement();
        }
        if (typeof this._defaultValue === 'function') {
            return DataTypes.tryCoerce(this._defaultValue(), this._dataType);
        }
        return DataTypes.cloneValue(this._defaultValue);
    }

    // ---- expression ------------------------------------------------------------

    /** Expression text (string), JS function (extension) or null. */
    get expression() {
        return this._expressionFn || this._expressionText;
    }

    set expression(value) {
        if (value === null || value === undefined || (typeof value === 'string' && value.trim() === '')) {
            this._expressionText = null;
            this._expression = null;
            this._expressionFn = null;
            this._touch();
            return;
        }
        if (this._autoIncrement || this._unique || (this._table && this.unique)) {
            throw new SchemaMismatchError(`Cannot create an expression on column '${this._columnName}' that has AutoIncrement or Unique.`);
        }
        if (typeof value === 'function') {
            this._expressionFn = value;
            this._expressionText = null;
            this._expression = null;
        } else {
            const compiled = new DataExpression(String(value));
            if (this._table) {
                compiled.validate(this._table);
                if (compiled.referencesColumn(this._columnName, this._table.caseSensitive)) {
                    throw new EvaluateError(`Cannot set Expression property due to circular reference in the expression.`);
                }
            }
            this._expression = compiled;
            this._expressionText = String(value);
            this._expressionFn = null;
        }
        this._touch();
    }

    get isComputed() {
        return this._expression !== null || this._expressionFn !== null;
    }

    _evaluate(row, version, stack) {
        const guard = stack || new Set();
        if (guard.has(this)) {
            throw new EvaluateError(`Cannot evaluate expression column '${this._columnName}': circular reference detected.`);
        }
        guard.add(this);
        try {
            let value;
            if (this._expressionFn) {
                value = this._expressionFn(row, row, this._table, version);
            } else {
                value = this._expression.evaluate({ table: this._table, row, version, stack: guard });
            }
            if (value === undefined) {
                return null;
            }
            return this._dataType === 'any' ? value : DataTypes.tryCoerce(value, this._dataType);
        } finally {
            guard.delete(this);
        }
    }

    // ---- misc -----------------------------------------------------------------

    get columnMapping() {
        return this._columnMapping;
    }

    set columnMapping(value) {
        this._columnMapping = MappingType.normalize(value);
    }

    get dateTimeMode() {
        return this._dateTimeMode;
    }

    set dateTimeMode(value) {
        this._dateTimeMode = DataSetDateTime.normalize(value);
    }

    _touch() {
        if (this._table) {
            this._table._invalidateIndexes();
            this._table._notifyChanged();
        }
    }

    /** Creates a detached copy of this column definition. */
    clone() {
        const column = new DataColumn(this._columnName, this._dataType, {
            allowNull: this._allowNull,
            readOnly: this._readOnly,
            maxLength: this._maxLength,
            caption: this._caption,
            autoIncrementSeed: this._autoIncrementSeed,
            autoIncrementStep: this._autoIncrementStep,
            columnMapping: this._columnMapping,
            dateTimeMode: this._dateTimeMode,
            namespace: this.namespace,
            prefix: this.prefix,
            sourceColumn: this.sourceColumn,
            metadata: this.metadata,
            extendedProperties: this.extendedProperties
        });
        column._defaultValue = this._defaultValue;
        if (this._autoIncrement) {
            column._autoIncrement = true;
        }
        if (this._expressionFn) {
            column._expressionFn = this._expressionFn;
        } else if (this._expressionText) {
            column._expressionText = this._expressionText;
            column._expression = this._expression;
        }
        return column;
    }

    toString() {
        return this._columnName;
    }

    toJSON() {
        const { type, tableName, ...json } = DebugTableSerializer.columnToDebugView(this);
        return json;
    }

    toDebugView() {
        return DebugTableSerializer.columnToDebugView(this);
    }

    [NodeInspectFormatter.customInspectSymbol]() {
        return NodeInspectFormatter.inspectDataColumn(this);
    }
}

function normalizeMaxLength(value) {
    if (value === null || value === undefined || value === '' || Number(value) < 0) {
        return null;
    }
    const num = Number(value);
    return Number.isFinite(num) ? num : null;
}

module.exports = DataColumn;
