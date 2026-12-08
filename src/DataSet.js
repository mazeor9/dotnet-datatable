'use strict';

const EventEmitter = require('./core/EventEmitter');
const PropertyCollection = require('./core/PropertyCollection');
const DataTable = require('./DataTable');
const DataRelation = require('./DataRelation');
const DataTableCollection = require('./collections/DataTableCollection');
const DataRelationCollection = require('./collections/DataRelationCollection');
const ForeignKeyConstraint = require('./constraints/ForeignKeyConstraint');
const DataRowState = require('./enums/DataRowState');
const { LoadOption, MissingSchemaAction, Rule, SerializationFormat, normalizeRowStates } = require('./enums');
const { DebugSchemaSerializer, DebugTableSerializer, NodeInspectFormatter } = require('./debug');
const { ConstraintViolationError, SchemaMismatchError } = require('./errors');

/**
 * DataSet (System.Data.DataSet): an in-memory database of DataTables, DataRelations and
 * constraints.
 *
 * Events: mergeFailed { table, conflict }, initialized.
 */
class DataSet extends EventEmitter {
    constructor(dataSetName = 'NewDataSet') {
        super();
        this._dataSetName = dataSetName === null || dataSetName === undefined ? '' : String(dataSetName);
        this.namespace = '';
        this.prefix = '';
        this._caseSensitive = false;
        this._locale = undefined;
        this._enforceConstraints = true;
        this._initializing = false;
        this.remotingFormat = SerializationFormat.Xml;
        this.extendedProperties = new PropertyCollection();
        this.tables = new DataTableCollection(this);
        this.relations = new DataRelationCollection(this);
    }

    static fromRecordsets(recordsets, options = {}) {
        return require('./mapping/DataSetLoader').fromRecordsets(recordsets, options);
    }

    static fromQueryResult(queryResult, options = {}) {
        return require('./mapping/DataSetLoader').fromQueryResult(queryResult, options);
    }

    // ---- properties ------------------------------------------------------------------

    get dataSetName() {
        return this._dataSetName;
    }

    set dataSetName(value) {
        this._dataSetName = value === null || value === undefined ? '' : String(value);
    }

    get caseSensitive() {
        return this._caseSensitive;
    }

    set caseSensitive(value) {
        const next = value === true;
        if (next === this._caseSensitive) return;
        const affected = this.tables.toArray().filter(table => table._caseSensitive === null);
        this._caseSensitive = next;
        for (const table of affected) table._onCaseSensitiveChanged();
    }

    get locale() {
        return this._locale;
    }

    set locale(value) {
        this._locale = value === null || value === '' ? undefined : value;
        for (const table of this.tables) {
            if (table._locale === null) table._notifyChanged();
        }
    }

    /**
     * When false, unique / foreign key / not-null constraints are not checked. Setting it
     * back to true validates every row and throws (leaving it false) on violations.
     */
    get enforceConstraints() {
        return this._enforceConstraints;
    }

    set enforceConstraints(value) {
        const next = value !== false;
        if (next === this._enforceConstraints) return;
        if (!next) {
            this._enforceConstraints = false;
            return;
        }
        this._enforceConstraints = true;
        let firstError = null;
        for (const table of this.tables) {
            for (const constraint of table.constraints._uniques()) constraint._rebuild();
        }
        for (const table of this.tables) {
            const error = table._validateAllRows(true);
            if (error && !firstError) firstError = error;
        }
        if (firstError) {
            this._enforceConstraints = false;
            const error = new ConstraintViolationError(
                `Failed to enable constraints. One or more rows contain values violating non-null, unique, or foreign-key constraints. ${firstError.message}`
            );
            error.innerError = firstError;
            throw error;
        }
    }

    get hasErrors() {
        return this.tables.toArray().some(table => table.hasErrors);
    }

    get isInitialized() {
        return !this._initializing;
    }

    // ---- .NET API --------------------------------------------------------------------

    beginInit() {
        this._initializing = true;
        for (const table of this.tables) table.beginInit();
    }

    endInit() {
        for (const table of this.tables) table.endInit();
        this._initializing = false;
        this.emit('initialized', { dataSet: this });
    }

    acceptChanges() {
        for (const table of this.tables) table.acceptChanges();
    }

    rejectChanges() {
        for (const table of this.tables) table.rejectChanges();
    }

    /** Removes all rows from every table (children first, so foreign keys are respected). */
    clear() {
        const previous = this._enforceConstraints;
        this._enforceConstraints = false;
        try {
            for (const table of this.tables) table.clear();
        } finally {
            this._enforceConstraints = previous;
        }
    }

    /** Removes all tables, relations and constraints (DataSet.Reset). */
    reset() {
        this.relations.clear();
        for (const table of this.tables) {
            for (const fk of table.constraints._foreignKeys()) table.constraints._removeInternal(fk);
        }
        this.tables.clear();
    }

    /** Copies the structure: tables (schema), relations and constraints, but no data. */
    clone() {
        const copy = new DataSet(this.dataSetName);
        copy.namespace = this.namespace;
        copy.prefix = this.prefix;
        copy._caseSensitive = this._caseSensitive;
        copy._locale = this._locale;
        copy._enforceConstraints = this._enforceConstraints;
        copy.remotingFormat = this.remotingFormat;
        copy.extendedProperties = this.extendedProperties.clone();
        for (const table of this.tables) {
            copy.tables.add(table.clone());
        }
        this._copyRelationsAndForeignKeys(copy);
        return copy;
    }

    /** Copies structure and data, preserving row states (DataSet.Copy). */
    copy() {
        const copy = this.clone();
        const previous = copy._enforceConstraints;
        copy._enforceConstraints = false;
        try {
            for (const table of this.tables) {
                const target = copy.tables.get(table.tableName, table._namespace === null ? undefined : table.namespace) || copy.tables.get(table.tableName);
                for (const row of table.rows._rows) target._importRowInternal(row, false);
            }
        } finally {
            copy._enforceConstraints = previous;
        }
        return copy;
    }

    _copyRelationsAndForeignKeys(target) {
        const findTable = table => target.tables.get(table.tableName);
        const columnsIn = (table, columns) => columns.map(column => table.columns.get(column.columnName));
        for (const relation of this.relations) {
            const parent = findTable(relation.parentTable);
            const child = findTable(relation.childTable);
            const fk = relation._childKeyConstraint;
            const rel = new DataRelation(
                relation.relationName,
                columnsIn(parent, relation._parentColumns),
                columnsIn(child, relation._childColumns),
                false
            );
            rel.nested = relation.nested;
            rel.extendedProperties = relation.extendedProperties.clone();
            target.relations.add(rel);
            if (fk) {
                const copyFk = new ForeignKeyConstraint(fk.constraintName, rel._parentColumns, rel._childColumns);
                copyFk.deleteRule = fk.deleteRule;
                copyFk.updateRule = fk.updateRule;
                copyFk.acceptRejectRule = fk.acceptRejectRule;
                target._withoutEnforcement(() => child.constraints.add(copyFk));
                copyFk._relation = rel;
                rel._childKeyConstraint = copyFk;
                rel._createConstraints = true;
            }
            rel._parentKeyConstraint = parent.constraints._findUnique(rel._parentColumns);
        }
        // Foreign keys that are not tied to a relation.
        for (const table of this.tables) {
            for (const fk of table.constraints._foreignKeys()) {
                if (fk._relation) continue;
                const child = findTable(fk.table);
                const parent = findTable(fk.relatedTable);
                const copyFk = new ForeignKeyConstraint(fk.constraintName, columnsIn(parent, fk._relatedColumns), columnsIn(child, fk._columns));
                copyFk.deleteRule = fk.deleteRule;
                copyFk.updateRule = fk.updateRule;
                copyFk.acceptRejectRule = fk.acceptRejectRule;
                target._withoutEnforcement(() => child.constraints.add(copyFk));
            }
        }
    }

    _withoutEnforcement(fn) {
        const previous = this._enforceConstraints;
        this._enforceConstraints = false;
        try {
            return fn();
        } finally {
            this._enforceConstraints = previous;
        }
    }

    /**
     * Returns a copy of the DataSet with only the changed rows, plus the parent rows they
     * need to satisfy foreign keys, or null when there are no changes (DataSet.GetChanges).
     */
    getChanges(rowStates = null) {
        const states = normalizeRowStates(rowStates);
        const isWanted = row => (states ? states.has(row.rowState) : row.hasChanges());
        if (!this.tables.toArray().some(table => table.rows._rows.some(isWanted))) {
            return null;
        }
        const included = new Map(this.tables.toArray().map(table => [table, new Set()]));
        const include = (row) => {
            const set = included.get(row._table);
            if (set.has(row)) return;
            set.add(row);
            for (const relation of row._table.parentRelations) {
                const version = row._current ? 'default' : 'original';
                for (const parent of relation.getParentRows(row, version)) include(parent);
            }
        };
        for (const table of this.tables) {
            for (const row of table.rows._rows) {
                if (isWanted(row)) include(row);
            }
        }
        const copy = this.clone();
        copy._withoutEnforcement(() => {
            for (const table of this.tables) {
                const target = copy.tables.get(table.tableName);
                const set = included.get(table);
                for (const row of table.rows._rows) {
                    if (set.has(row)) target._importRowInternal(row, false);
                }
            }
        });
        return copy;
    }

    hasChanges(rowStates = null) {
        return this.tables.toArray().some(table => table.hasChanges(rowStates));
    }

    /**
     * Merges a DataSet, a DataTable or an array of DataRows into this DataSet (DataSet.Merge).
     *   merge(source)
     *   merge(source, preserveChanges)
     *   merge(source, preserveChanges, missingSchemaAction)
     *   merge(source, { preserveChanges, missingSchemaAction })
     */
    merge(source, preserveChangesOrOptions = false, missingSchemaAction = MissingSchemaAction.Add) {
        let preserveChanges = false;
        let action = missingSchemaAction;
        if (preserveChangesOrOptions && typeof preserveChangesOrOptions === 'object') {
            preserveChanges = preserveChangesOrOptions.preserveChanges === true;
            action = preserveChangesOrOptions.missingSchemaAction ?? MissingSchemaAction.Add;
        } else {
            preserveChanges = preserveChangesOrOptions === true;
        }
        action = MissingSchemaAction.normalize(action, MissingSchemaAction.Add);

        const result = { dataSetName: this.dataSetName, mergedTables: [], addedTables: [], ignoredTables: [], relationsAdded: [] };
        let sourceTables;
        let sourceDataSet = null;
        if (source instanceof DataSet) {
            if (source === this) return result;
            sourceDataSet = source;
            sourceTables = source.tables.toArray();
        } else if (source instanceof DataTable) {
            sourceTables = [source];
        } else if (Array.isArray(source)) {
            const byTable = new Map();
            for (const row of source) {
                if (!row || !row._table) continue;
                if (!byTable.has(row._table)) byTable.set(row._table, []);
                byTable.get(row._table).push(row);
            }
            sourceTables = [...byTable.entries()].map(([table, rows]) => ({ table, rows }));
        } else {
            throw new SchemaMismatchError('DataSet.merge() expects a DataSet, a DataTable or an array of DataRows.');
        }

        const previous = this._enforceConstraints;
        this._enforceConstraints = false;
        try {
            for (const item of sourceTables) {
                const sourceTable = item instanceof DataTable ? item : item.table;
                const rows = item instanceof DataTable ? null : item.rows;
                let target = this.tables.get(sourceTable.tableName);
                if (!target) {
                    if (action === MissingSchemaAction.Add || action === MissingSchemaAction.AddWithKey) {
                        target = this.tables.add(rows ? sourceTable.clone() : sourceTable.copy());
                        if (rows) {
                            for (const row of rows) target._importRowInternal(row, false);
                        }
                        result.addedTables.push(sourceTable.tableName);
                        continue;
                    }
                    if (action === MissingSchemaAction.Ignore) {
                        result.ignoredTables.push(sourceTable.tableName);
                        continue;
                    }
                    throw new SchemaMismatchError(`Table '${sourceTable.tableName}' does not exist in the DataSet`);
                }
                const summary = {
                    tableName: target.tableName, addedColumns: [], ignoredColumns: [], updatedRows: 0,
                    insertedRows: 0, preservedRows: 0, skippedRows: 0, primaryKeyAdded: null
                };
                target._mergeSchema(sourceTable, action, summary);
                target._mergeRows(rows || sourceTable.rows._rows, preserveChanges, summary);
                result.mergedTables.push({ tableName: target.tableName, result: summary });
            }
            if (sourceDataSet && (action === MissingSchemaAction.Add || action === MissingSchemaAction.AddWithKey)) {
                this._mergeRelationsFrom(sourceDataSet, result);
            }
        } finally {
            if (previous) {
                this.enforceConstraints = true;
            } else {
                this._enforceConstraints = previous;
            }
        }
        return result;
    }

    _mergeRelationsFrom(sourceDataSet, result) {
        for (const relation of sourceDataSet.relations) {
            const existing = this.relations.get(relation.relationName);
            const parent = this.tables.get(relation.parentTable.tableName);
            const child = this.tables.get(relation.childTable.tableName);
            if (existing) {
                const same = existing.parentTable === parent && existing.childTable === child
                    && existing._parentColumns.map(c => c.columnName).join('|') === relation._parentColumns.map(c => c.columnName).join('|')
                    && existing._childColumns.map(c => c.columnName).join('|') === relation._childColumns.map(c => c.columnName).join('|');
                if (!same) {
                    throw new SchemaMismatchError(`Relation '${relation.relationName}' already exists with a different definition`);
                }
                continue;
            }
            if (!parent || !child) continue;
            const parentColumns = relation._parentColumns.map(column => parent.columns.find(column.columnName));
            const childColumns = relation._childColumns.map(column => child.columns.find(column.columnName));
            if (parentColumns.includes(null) || childColumns.includes(null)) continue;
            const rel = this.relations.add(relation.relationName, parentColumns, childColumns, relation._childKeyConstraint !== null);
            rel.nested = relation.nested;
            if (relation._childKeyConstraint && rel._childKeyConstraint) {
                rel._childKeyConstraint.deleteRule = relation._childKeyConstraint.deleteRule;
                rel._childKeyConstraint.updateRule = relation._childKeyConstraint.updateRule;
                rel._childKeyConstraint.acceptRejectRule = relation._childKeyConstraint.acceptRejectRule;
            }
            result.relationsAdded.push(relation.relationName);
        }
    }

    /** Forward-only reader over the tables (DataSet.CreateDataReader). */
    createDataReader(...tables) {
        const DataTableReader = require('./reader/DataTableReader');
        const list = tables.length > 0 ? tables.flat().map(t => (t instanceof DataTable ? t : this.table(t))) : this.tables.toArray();
        return new DataTableReader(list);
    }

    /**
     * Fills tables from a reader with multiple result sets (DataSet.Load).
     * @param {*} reader DataTableReader / IDataReader-like object
     * @param {string} loadOption LoadOption
     * @param {...(DataTable|string)} tables target tables (created when given as names)
     */
    load(reader, loadOption = LoadOption.PreserveChanges, ...tables) {
        const targets = tables.flat().map(item => {
            if (item instanceof DataTable) return item;
            return this.tables.get(item) || this.tables.add(item);
        });
        let index = 0;
        do {
            let target = targets[index];
            if (!target) {
                const name = typeof reader._currentTableName === 'function' ? reader._currentTableName() : null;
                target = (name && this.tables.get(name)) || this.tables.add(name || undefined);
            }
            reader._autoAdvance = false;
            target.load(reader, loadOption);
            index++;
        } while (typeof reader.nextResult === 'function' && reader.nextResult());
        return this;
    }

    // ---- XML -------------------------------------------------------------------------

    getXml() {
        return require('./xml/XmlSerializer').writeDataSetXml(this, { declaration: false });
    }

    getXmlSchema() {
        return require('./xml/XmlSerializer').writeDataSetSchema(this, {});
    }

    /**
     * Writes the DataSet as XML (DataSet.WriteXml).
     * @param {string|Function|object} [target] file path, writer callback / stream, or omitted
     * @param {string|object} [modeOrOptions] XmlWriteMode or options
     */
    writeXml(target = undefined, modeOrOptions = undefined) {
        const xml = require('./xml/XmlSerializer');
        return xml.output(xml.writeDataSetXml(this, xml.normalizeWriteOptions(target, modeOrOptions)), target);
    }

    writeXmlSchema(target = undefined) {
        const xml = require('./xml/XmlSerializer');
        return xml.output(xml.writeDataSetSchema(this, {}), target);
    }

    /** Reads XML data and/or schema (DataSet.ReadXml). Returns the XmlReadMode used. */
    readXml(source, mode = undefined) {
        return require('./xml/XmlSerializer').readDataSetXml(this, source, mode);
    }

    readXmlSchema(source) {
        return require('./xml/XmlSerializer').readDataSetSchema(this, source);
    }

    /** Infers the schema from an XML document without loading data (DataSet.InferXmlSchema). */
    inferXmlSchema(source) {
        return require('./xml/XmlSerializer').readDataSetXml(this, source, 'InferSchema', { schemaOnly: true });
    }

    toString() {
        return this.dataSetName;
    }

    // =====================================================================
    // 2.x API (extensions kept for compatibility)
    // =====================================================================

    addTable(tableNameOrTable) {
        return this.tables.add(tableNameOrTable);
    }

    removeTable(tableNameOrTable) {
        if (!this.tables.contains(tableNameOrTable && tableNameOrTable.tableName ? tableNameOrTable.tableName : tableNameOrTable)) {
            throw new SchemaMismatchError(`Table '${tableNameOrTable}' does not exist in the DataSet`);
        }
        return this.tables.remove(tableNameOrTable, { force: true });
    }

    /** Table by name; throws when it does not exist. */
    table(tableName) {
        const table = this.tables.item(tableName);
        if (!table) {
            throw new SchemaMismatchError(`Table '${tableName}' does not exist in the DataSet`);
        }
        return table;
    }

    hasTable(tableName) {
        return this.tables.contains(tableName);
    }

    /**
     * Adds a relation:
     *   addRelation(name, parentColumn(s), childColumn(s), createConstraints = true)
     *   addRelation(name, 'ParentTable', 'ChildTable', 'parentCol' | [...], 'childCol' | [...], createConstraints = true)
     */
    addRelation(relationName, parentTableOrColumns, childTableOrColumns, parentColumnNames = undefined, childColumnNames = undefined, createConstraints = true) {
        let parentColumns = parentTableOrColumns;
        let childColumns = childTableOrColumns;
        let create = createConstraints;
        if (typeof parentTableOrColumns === 'string' || parentTableOrColumns instanceof DataTable) {
            const parentTable = parentTableOrColumns instanceof DataTable ? parentTableOrColumns : this.table(parentTableOrColumns);
            const childTable = childTableOrColumns instanceof DataTable ? childTableOrColumns : this.table(childTableOrColumns);
            parentColumns = (Array.isArray(parentColumnNames) ? parentColumnNames : [parentColumnNames]).map(name => parentTable.columns.get(name));
            childColumns = (Array.isArray(childColumnNames) ? childColumnNames : [childColumnNames]).map(name => childTable.columns.get(name));
        } else if (typeof parentColumnNames === 'boolean') {
            create = parentColumnNames;
        }
        return this.relations.add(relationName, parentColumns, childColumns, create !== false);
    }

    removeRelation(relationName) {
        const relation = this.relations.get(relationName);
        if (relation) {
            this.relations.remove(relation);
            if (relation._childKeyConstraint) {
                relation.childTable.constraints._removeInternal(relation._childKeyConstraint);
                relation._childKeyConstraint = null;
            }
        }
    }

    getRelations(tableName = undefined) {
        if (tableName === undefined) return this.relations.toArray();
        const name = tableName instanceof DataTable ? tableName.tableName : tableName;
        return this.relations.filter(rel => rel.parentTable.tableName === name || rel.childTable.tableName === name);
    }

    getRelation(relationName) {
        const relation = this.relations.get(relationName);
        if (!relation) {
            throw new SchemaMismatchError(`Relation '${relationName}' does not exist`);
        }
        return relation;
    }

    getChildRows(parentRow, relationName) {
        return this.getRelation(relationName).getChildRows(parentRow);
    }

    getParentRow(childRow, relationName) {
        return this.getRelation(relationName).getParentRow(childRow);
    }

    /**
     * Configures the foreign key of a relation (creating it if needed).
     * options: { deleteRule, updateRule, acceptRejectRule, name } — rules: 'cascade',
     * 'setNull', 'setDefault', 'none' / 'restrict'.
     */
    addForeignKeyConstraint(relationName, options = {}) {
        const relation = this.getRelation(relationName);
        let fk = relation._childKeyConstraint;
        if (!fk) {
            const name = options.name || relation.relationName;
            fk = new ForeignKeyConstraint(relation.childTable.constraints.contains(name) ? '' : name, relation._parentColumns, relation._childColumns);
            relation.childTable.constraints.add(fk);
            fk._relation = relation;
            relation._childKeyConstraint = fk;
            relation._parentKeyConstraint = relation.parentTable.constraints._findUnique(relation._parentColumns);
        } else if (options.name && options.name !== fk.constraintName) {
            fk.constraintName = options.name;
        }
        fk.deleteRule = options.deleteRule ?? options.onDelete ?? Rule.None;
        fk.updateRule = options.updateRule ?? options.onUpdate ?? Rule.None;
        if (options.acceptRejectRule !== undefined) fk.acceptRejectRule = options.acceptRejectRule;
        return fk;
    }

    getForeignKeyConstraints() {
        return this.tables.toArray().flatMap(table => table.constraints._foreignKeys());
    }

    getChangeSet(options = {}) {
        const { DataSetChangeSet } = require('./changeTracking');
        return DataSetChangeSet.fromDataSet(this, options);
    }

    getCommands(options = {}) {
        return {
            dataSetName: this.dataSetName,
            tables: this.tables.toArray()
                .map(table => table.getCommands(options))
                .filter(commands => options.includeUnchangedTables === true
                    || commands.inserts.length + commands.updates.length + commands.deletes.length > 0)
        };
    }

    applyChangeSet(changeSet, options = {}) {
        return require('./changeTracking/applyChangeSet').applyDataSetChangeSet(this, changeSet, options);
    }

    toJSON() {
        return {
            dataSetName: this.dataSetName,
            tables: this.tables.toArray().map(table => table.toJSON()),
            relations: this.relations.toArray().map(DebugSchemaSerializer.serializeRelation)
        };
    }

    /** Serializes schema, data (with row states), relations and foreign keys to JSON. */
    serialize(options = {}) {
        const payload = {
            format: 'dotnet-dataset',
            version: 3,
            dataSetName: this.dataSetName,
            namespace: this.namespace || undefined,
            prefix: this.prefix || undefined,
            caseSensitive: this.caseSensitive,
            locale: this.locale,
            enforceConstraints: this.enforceConstraints === true,
            extendedProperties: this.extendedProperties.size ? this.extendedProperties.toObject() : undefined,
            tables: this.tables.toArray().map(table => ({
                tableName: table.tableName,
                payload: table.serialize({ asObject: true })
            })),
            relations: this.relations.toArray().map(rel => ({
                relationName: rel.relationName,
                parentTable: rel.parentTable.tableName,
                parentColumns: rel._parentColumns.map(column => column.columnName),
                childTable: rel.childTable.tableName,
                childColumns: rel._childColumns.map(column => column.columnName),
                nested: rel.nested || undefined,
                createConstraints: rel._childKeyConstraint !== null
            })),
            foreignKeyConstraints: this.getForeignKeyConstraints().map(fk => ({
                name: fk.constraintName,
                relationName: fk._relation ? fk._relation.relationName : undefined,
                parentTable: fk.relatedTable.tableName,
                parentColumns: fk._relatedColumns.map(column => column.columnName),
                childTable: fk.table.tableName,
                childColumns: fk._columns.map(column => column.columnName),
                deleteRule: fk.deleteRule,
                updateRule: fk.updateRule,
                acceptRejectRule: fk.acceptRejectRule
            }))
        };
        if (options.asObject === true) return payload;
        return JSON.stringify(payload, DataTable._serializationReplacer, options.space);
    }

    static deserialize(input) {
        const payload = typeof input === 'string' ? JSON.parse(input, DataTable._serializationReviver) : input;
        if (!payload || typeof payload !== 'object') {
            throw new SchemaMismatchError('Invalid DataSet serialized payload.');
        }
        const ds = new DataSet(payload.dataSetName || '');
        if (payload.namespace) ds.namespace = payload.namespace;
        if (payload.prefix) ds.prefix = payload.prefix;
        if (payload.caseSensitive !== undefined) ds.caseSensitive = payload.caseSensitive === true;
        if (payload.locale) ds.locale = payload.locale;
        if (payload.extendedProperties) ds.extendedProperties.assign(payload.extendedProperties);
        ds._enforceConstraints = false;

        for (const item of Array.isArray(payload.tables) ? payload.tables : []) {
            const table = DataTable.deserialize(item.payload);
            if (item.tableName) table._tableName = item.tableName;
            ds.tables.add(table);
        }
        const fks = Array.isArray(payload.foreignKeyConstraints) ? payload.foreignKeyConstraints : [];
        for (const rel of Array.isArray(payload.relations) ? payload.relations : []) {
            if (!rel) continue;
            const parentColumns = rel.parentColumns || [rel.parentColumn];
            const childColumns = rel.childColumns || [rel.childColumn];
            const isV3 = Array.isArray(rel.parentColumns);
            const create = isV3 ? rel.createConstraints !== false : fks.some(fk => fk.relationName === rel.relationName);
            const relation = ds.addRelation(rel.relationName, rel.parentTable, rel.childTable, parentColumns, childColumns, create);
            if (rel.nested) relation.nested = true;
        }
        for (const fk of fks) {
            if (!fk) continue;
            if (fk.relationName && ds.relations.contains(fk.relationName)) {
                const relation = ds.relations.get(fk.relationName);
                const constraint = relation._childKeyConstraint || ds.addForeignKeyConstraint(fk.relationName, { name: fk.name });
                if (fk.name && constraint.constraintName !== fk.name && !relation.childTable.constraints.contains(fk.name)) constraint.constraintName = fk.name;
                constraint.deleteRule = fk.deleteRule;
                constraint.updateRule = fk.updateRule;
                if (fk.acceptRejectRule) constraint.acceptRejectRule = fk.acceptRejectRule;
                continue;
            }
            if (!fk.parentTable) continue;
            const parent = ds.table(fk.parentTable);
            const child = ds.table(fk.childTable);
            const constraint = new ForeignKeyConstraint(fk.name || '',
                fk.parentColumns.map(name => parent.columns.get(name)),
                fk.childColumns.map(name => child.columns.get(name)));
            constraint.deleteRule = fk.deleteRule;
            constraint.updateRule = fk.updateRule;
            if (fk.acceptRejectRule) constraint.acceptRejectRule = fk.acceptRejectRule;
            child.constraints.add(constraint);
        }
        if (payload.enforceConstraints !== false) {
            ds.enforceConstraints = true;
        }
        return ds;
    }

    toDebugView(options = {}) {
        return DebugTableSerializer.dataSetToDebugView(this, options);
    }

    getSchema() {
        return DebugSchemaSerializer.getDataSetSchema(this);
    }

    [NodeInspectFormatter.customInspectSymbol]() {
        return NodeInspectFormatter.inspectDataSet(this);
    }

    /** Row counts per state across the DataSet (extension). */
    getChangesSummary() {
        const summary = { addedCount: 0, modifiedCount: 0, deletedCount: 0, unchangedCount: 0, tables: [] };
        for (const table of this.tables) {
            const tableSummary = table.getChangesSummary();
            summary.addedCount += tableSummary.addedCount;
            summary.modifiedCount += tableSummary.modifiedCount;
            summary.deletedCount += tableSummary.deletedCount;
            summary.unchangedCount += tableSummary.unchangedCount;
            summary.tables.push({ tableName: table.tableName, ...tableSummary });
        }
        summary.hasChanges = summary.addedCount + summary.modifiedCount + summary.deletedCount > 0;
        return summary;
    }

    /** Rows across the DataSet in a given state (extension). */
    getRowsByState(state) {
        const normalized = DataRowState.normalize(state, state);
        return this.tables.toArray().flatMap(table => table.getRowsByState(normalized));
    }
}

module.exports = DataSet;
