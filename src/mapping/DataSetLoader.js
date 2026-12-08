const DataSet = require('../DataSet');
const DataTable = require('../DataTable');
const QueryResultMapper = require('./QueryResultMapper');
const { SchemaMismatchError } = require('../errors');

class DataSetLoader {
    static fromRecordsets(recordsets, options = {}) {
        if (!Array.isArray(recordsets)) {
            throw new SchemaMismatchError('DataSet.fromRecordsets() expects an array of recordsets.');
        }

        const dataSet = new DataSet(options.dataSetName || options.name || 'NewDataSet');
        const tableNames = options.tableNames || options.tables || [];

        recordsets.forEach((recordset, index) => {
            const tableOptions = resolveTableOptions(options, tableNames, index);
            const tableName = tableOptions.tableName || tableOptions.name || `Table${index + 1}`;
            const table = DataTable.fromRows(recordset || [], {
                ...options,
                ...tableOptions,
                tableName
            });
            dataSet.addTable(table);
        });

        addRelations(dataSet, options.relations || [], options.createConstraints !== false);
        return dataSet;
    }

    static fromQueryResult(queryResult, options = {}) {
        const mapped = QueryResultMapper.map(queryResult, options);
        return this.fromRecordsets(mapped.recordsets || [mapped.rows], {
            ...options,
            provider: mapped.provider
        });
    }
}

function resolveTableOptions(options, tableNames, index) {
    const tableOption = tableNames[index];
    if (typeof tableOption === 'string') {
        return { tableName: tableOption };
    }
    if (tableOption && typeof tableOption === 'object') {
        return tableOption;
    }

    if (Array.isArray(options.tableOptions)) {
        return options.tableOptions[index] || {};
    }

    return {};
}

function addRelations(dataSet, relations, createConstraints) {
    for (const relation of relations) {
        const added = dataSet.addRelation(
            relation.name || relation.relationName,
            relation.parentTable,
            relation.childTable,
            relation.parentColumns || relation.parentColumn,
            relation.childColumns || relation.childColumn,
            relation.createConstraints !== undefined ? relation.createConstraints !== false : createConstraints
        );
        if (relation.nested) {
            added.nested = true;
        }
        const fk = added.childKeyConstraint;
        if (fk) {
            if (relation.deleteRule !== undefined) fk.deleteRule = relation.deleteRule;
            if (relation.updateRule !== undefined) fk.updateRule = relation.updateRule;
            if (relation.acceptRejectRule !== undefined) fk.acceptRejectRule = relation.acceptRejectRule;
        }
    }
}

module.exports = DataSetLoader;
