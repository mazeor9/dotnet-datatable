'use strict';

const DataTypes = require('../core/DataTypes');
const { ColumnNotFoundError, InvalidRowStateError, TypeMismatchError } = require('../errors');

/**
 * DataTableReader (System.Data.DataTableReader): a forward-only, read-only cursor over
 * the rows of one or more DataTables (one result set per table). Deleted rows are
 * skipped. Usable with DataTable.load() / DataSet.load() and with `for...of`
 * (yields plain objects for the current result set).
 */
class DataTableReader {
    constructor(tables) {
        const list = Array.isArray(tables) ? tables : [tables];
        if (list.length === 0 || list.some(table => !table || !table.columns)) {
            throw new InvalidRowStateError('DataTableReader requires at least one DataTable.');
        }
        this._tables = list;
        this._tableIndex = 0;
        this._closed = false;
        this._autoAdvance = true;
        this._startResult();
    }

    /** Creates a reader over an array of plain objects (schema inferred). */
    static fromObjects(objects, options = {}) {
        const DataTable = require('../DataTable');
        return DataTable.fromObjects(objects, { tableName: options.tableName || 'Table', ...options }).createDataReader();
    }

    _startResult() {
        const table = this._tables[this._tableIndex];
        this._columns = table ? table.columns.toArray() : [];
        this._rows = table ? table.rows._rows.filter(row => row._current !== null) : [];
        this._position = -1;
        this._row = null;
    }

    _assertOpen() {
        if (this._closed) {
            throw new InvalidRowStateError('Invalid attempt to read when the reader is closed.');
        }
    }

    _assertRow() {
        this._assertOpen();
        if (!this._row) {
            throw new InvalidRowStateError('No data exists for the row/column.');
        }
    }

    _currentTableName() {
        const table = this._tables[this._tableIndex];
        return table ? table.tableName : null;
    }

    get isClosed() {
        return this._closed;
    }

    get depth() {
        return 0;
    }

    get recordsAffected() {
        return 0;
    }

    get hasRows() {
        this._assertOpen();
        return this._rows.length > 0;
    }

    get fieldCount() {
        this._assertOpen();
        return this._columns.length;
    }

    /** Advances to the next row of the current result set. */
    read() {
        this._assertOpen();
        while (this._position + 1 < this._rows.length) {
            this._position += 1;
            const row = this._rows[this._position];
            if (row._current !== null && row._table === this._tables[this._tableIndex]) {
                this._row = row;
                return true;
            }
        }
        this._position = this._rows.length;
        this._row = null;
        return false;
    }

    /** Advances to the next table. */
    nextResult() {
        this._assertOpen();
        if (this._tableIndex + 1 >= this._tables.length) {
            this._tableIndex = this._tables.length;
            this._startResult();
            return false;
        }
        this._tableIndex += 1;
        this._startResult();
        return true;
    }

    close() {
        this._closed = true;
    }

    dispose() {
        this.close();
    }

    _column(ordinal) {
        const column = this._columns[ordinal];
        if (!column) {
            throw new RangeError(`Index ${ordinal} is out of range (fieldCount ${this._columns.length}).`);
        }
        return column;
    }

    getName(ordinal) {
        return this._column(ordinal).columnName;
    }

    getOrdinal(name) {
        const table = this._tables[this._tableIndex];
        const column = table ? table.columns.find(name) : null;
        if (!column) {
            throw new ColumnNotFoundError(`Column '${name}' does not belong to table ${table ? table.tableName : ''}.`);
        }
        return this._columns.indexOf(column);
    }

    getDataTypeName(ordinal) {
        return this._column(ordinal).dataType;
    }

    getFieldType(ordinal) {
        return DataTypes.getType(this._column(ordinal).dataType).netName;
    }

    getValue(ordinal) {
        this._assertRow();
        return this._row._readValue(this._column(ordinal), 'current');
    }

    /** Values of the current row (fills `target` when given, like GetValues(object[])). */
    getValues(target = undefined) {
        this._assertRow();
        const values = this._columns.map(column => this._row._readValue(column, 'current'));
        if (Array.isArray(target)) {
            const count = Math.min(target.length, values.length);
            for (let i = 0; i < count; i++) target[i] = values[i];
            return count;
        }
        return values;
    }

    /** reader.item(ordinal | name) */
    item(ordinalOrName) {
        return this.getValue(typeof ordinalOrName === 'number' ? ordinalOrName : this.getOrdinal(ordinalOrName));
    }

    get(ordinalOrName) {
        return this.item(ordinalOrName);
    }

    isDBNull(ordinal) {
        const value = this.getValue(ordinal);
        return value === null || value === undefined;
    }

    _typed(ordinal, type) {
        const value = this.getValue(ordinal);
        if (value === null || value === undefined) {
            throw new TypeMismatchError(`Data is Null. This method or property cannot be called on Null values (column '${this.getName(ordinal)}').`);
        }
        return DataTypes.coerce(value, type);
    }

    getString(ordinal) { return this._typed(ordinal, 'string'); }
    getChar(ordinal) { return this._typed(ordinal, 'char'); }
    getBoolean(ordinal) { return this._typed(ordinal, 'boolean'); }
    getByte(ordinal) { return this._typed(ordinal, 'byte'); }
    getInt16(ordinal) { return this._typed(ordinal, 'int16'); }
    getInt32(ordinal) { return this._typed(ordinal, 'int32'); }
    getInt64(ordinal) { return this._typed(ordinal, 'bigint'); }
    getFloat(ordinal) { return this._typed(ordinal, 'single'); }
    getDouble(ordinal) { return this._typed(ordinal, 'number'); }
    getDecimal(ordinal) { return this._typed(ordinal, 'decimal'); }
    getDateTime(ordinal) { return this._typed(ordinal, 'date'); }
    getTimeSpan(ordinal) { return this._typed(ordinal, 'timespan'); }
    getGuid(ordinal) { return this._typed(ordinal, 'guid'); }

    getBytes(ordinal) {
        return this._typed(ordinal, 'buffer');
    }

    /**
     * Describes the columns of the current result set (DataTableReader.GetSchemaTable):
     * one row per column with ColumnName, ColumnOrdinal, ColumnSize, DataType, AllowDBNull,
     * IsKey, IsUnique, IsAutoIncrement, AutoIncrementSeed, AutoIncrementStep, IsReadOnly,
     * DefaultValue, Expression, BaseTableName, BaseColumnName.
     */
    getSchemaTable() {
        this._assertOpen();
        const DataTable = require('../DataTable');
        const table = this._tables[this._tableIndex];
        const schema = new DataTable('SchemaTable');
        const columns = [
            ['ColumnName', 'string'], ['ColumnOrdinal', 'integer'], ['ColumnSize', 'integer'], ['NumericPrecision', 'integer'],
            ['NumericScale', 'integer'], ['DataType', 'string'], ['ProviderType', 'string'], ['IsLong', 'boolean'],
            ['AllowDBNull', 'boolean'], ['IsReadOnly', 'boolean'], ['IsRowVersion', 'boolean'], ['IsUnique', 'boolean'],
            ['IsKey', 'boolean'], ['IsAutoIncrement', 'boolean'], ['BaseCatalogName', 'string'], ['BaseSchemaName', 'string'],
            ['BaseTableName', 'string'], ['BaseColumnName', 'string'], ['AutoIncrementSeed', 'any'], ['AutoIncrementStep', 'any'],
            ['DefaultValue', 'any'], ['Expression', 'string'], ['ColumnMapping', 'string'], ['BaseTableNamespace', 'string'],
            ['BaseColumnNamespace', 'string']
        ];
        for (const [name, type] of columns) schema.columns.add(name, type);
        if (!table) return schema;
        const pk = new Set(table._primaryKeyColumns());
        for (const column of this._columns) {
            schema.rows.add({
                ColumnName: column.columnName,
                ColumnOrdinal: column.ordinal,
                ColumnSize: column.maxLength,
                DataType: column.dataType,
                ProviderType: column.dataType,
                IsLong: false,
                AllowDBNull: column.allowNull,
                IsReadOnly: column.readOnly,
                IsRowVersion: false,
                IsUnique: column.unique,
                IsKey: pk.has(column),
                IsAutoIncrement: column.autoIncrement,
                BaseTableName: table.tableName,
                BaseColumnName: column.columnName,
                AutoIncrementSeed: column.autoIncrementSeed,
                AutoIncrementStep: column.autoIncrementStep,
                DefaultValue: typeof column.defaultValue === 'function' ? null : column.defaultValue,
                Expression: column.expression || null,
                ColumnMapping: column.columnMapping,
                BaseTableNamespace: table.namespace,
                BaseColumnNamespace: column.namespace || ''
            });
        }
        schema.acceptChanges();
        return schema;
    }

    /** Iterates the remaining rows of the current result set as plain objects. */
    *[Symbol.iterator]() {
        while (this.read()) {
            const output = {};
            this._columns.forEach(column => { output[column.columnName] = this._row._readValue(column, 'current'); });
            yield output;
        }
    }
}

module.exports = DataTableReader;
