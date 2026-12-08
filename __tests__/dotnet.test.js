'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
    DataTable,
    DataSet,
    DataColumn,
    DataView,
    DataRelation,
    DataRowView,
    DataTableReader,
    DataExpression,
    Enumerable,
    UniqueConstraint,
    ForeignKeyConstraint,
    DataRowState,
    DataRowVersion,
    DataRowAction,
    DataViewRowState,
    LoadOption,
    Rule,
    AcceptRejectRule,
    XmlWriteMode,
    XmlReadMode,
    MissingSchemaAction,
    ConstraintException,
    DeletedRowInaccessibleError,
    DuplicatePrimaryKeyError,
    InvalidConstraintError,
    NoNullAllowedError,
    ReadOnlyColumnError,
    RowNotInTableError,
    VersionNotFoundError,
    ExpressionSyntaxError,
    DuplicateNameError
} = require('../src');

function createOrdersDataSet() {
    const ds = new DataSet('Shop');
    const customers = ds.tables.add('Customers');
    customers.columns.add('Id', 'int32');
    customers.columns.add('Name', 'string');
    customers.columns.add('Country', 'string');
    customers.primaryKey = [customers.columns.get('Id')];

    const orders = ds.tables.add('Orders');
    const orderId = orders.columns.add('OrderId', 'int32');
    orderId.autoIncrement = true;
    orderId.autoIncrementSeed = 1;
    orderId.autoIncrementStep = 1;
    orders.columns.add('CustomerId', 'int32');
    orders.columns.add('Total', 'decimal');
    orders.primaryKey = [orderId];

    ds.relations.add('CustomerOrders', customers.columns.get('Id'), orders.columns.get('CustomerId'));

    customers.rows.add([1, 'Mario', 'IT']);
    customers.rows.add([2, 'Anna', 'IT']);
    customers.rows.add([3, 'John', 'US']);
    orders.rows.add([null, 1, 100]);
    orders.rows.add([null, 1, 50]);
    orders.rows.add([null, 2, 70]);
    orders.rows.add([null, 3, 10]);
    ds.acceptChanges();
    return ds;
}

// ---------------------------------------------------------------------------
// DataColumn / schema
// ---------------------------------------------------------------------------

test('DataColumn: .NET constructor overloads, typed accessors and auto-increment', () => {
    const table = new DataTable('People');
    const id = new DataColumn('Id', 'System.Int32');
    id.autoIncrement = true;
    id.autoIncrementSeed = 100;
    id.autoIncrementStep = 10;
    table.columns.add(id);
    table.columns.add(new DataColumn('First', 'string'));
    table.columns.add(new DataColumn('Last', 'string'));
    table.columns.add(new DataColumn('Full', 'string', "First + ' ' + Last"));
    table.columns.add();

    assert.equal(table.columns.count, 5);
    assert.equal(table.columns[4].columnName, 'Column1');
    assert.equal(id.dataTypeName, 'System.Int32');

    const a = table.newRow();
    a.First = 'Mario';
    a.Last = 'Rossi';
    table.rows.add(a);
    const b = table.rows.add({ First: 'Anna', Last: 'Bianchi' });

    assert.equal(a.Id, 100);
    assert.equal(b.Id, 110);
    assert.equal(a.Full, 'Mario Rossi');
    assert.equal(a.get('Full'), 'Mario Rossi');
    assert.throws(() => a.set('Full', 'x'), ReadOnlyColumnError);
    assert.deepEqual(a.itemArray, [100, 'Mario', 'Rossi', 'Mario Rossi', null]);
});

test('DataColumnCollection: indexer, rename, ordinal, remove and duplicate names', () => {
    const table = new DataTable('T');
    table.columns.add('A', 'string');
    table.columns.add('B', 'int32');
    table.rows.add(['x', 1]);

    assert.equal(table.columns[0].columnName, 'A');
    assert.equal(table.columns.indexOf('b'), 1);
    assert.throws(() => table.columns.add('a'), DuplicateNameError);

    table.columns.get('A').columnName = 'Alpha';
    assert.equal(table.rows[0].get('Alpha'), 'x');
    assert.equal(table.rows[0].Alpha, 'x');

    table.columns.get('B').setOrdinal(0);
    assert.deepEqual(table.columns.toArray().map(c => c.columnName), ['B', 'Alpha']);
    assert.deepEqual(table.rows[0].itemArray, [1, 'x']);

    table.columns.remove('Alpha');
    assert.equal(table.columns.contains('Alpha'), false);
    assert.equal(table.rows[0].Alpha, undefined);
});

test('DataColumn: changing dataType converts existing values', () => {
    const table = new DataTable('T');
    table.columns.add('n', 'string');
    table.rows.add(['42']);
    table.columns.get('n').dataType = 'int32';
    assert.equal(table.rows[0].get('n'), 42);
});

test('Primary key property, allowNull enforcement and composite find', () => {
    const table = new DataTable('T');
    table.columns.add('a', 'int32');
    table.columns.add('b', 'string');
    table.columns.add('v', 'string');
    table.primaryKey = [table.columns.get('a'), table.columns.get('b')];

    assert.equal(table.columns.get('a').allowNull, false);
    table.rows.add([1, 'x', 'first']);
    table.rows.add([1, 'y', 'second']);
    assert.throws(() => table.rows.add([1, 'X', 'dup']), DuplicatePrimaryKeyError);
    assert.throws(() => table.rows.add([null, 'z', 'null key']), NoNullAllowedError);
    assert.equal(table.rows.find([1, 'y']).get('v'), 'second');
    assert.equal(table.rows.find([1, 'Y']).get('v'), 'second');
    table.caseSensitive = true;
    assert.equal(table.rows.find([1, 'Y']), null);
});

// ---------------------------------------------------------------------------
// DataRow versions & states
// ---------------------------------------------------------------------------

test('DataRow: state machine follows .NET (Added delete detaches, Deleted rows hide current values)', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.columns.add('name', 'string');
    table.primaryKey = [table.columns.get('id')];

    const added = table.rows.add([1, 'A']);
    assert.equal(added.rowState, DataRowState.Added);
    added.delete();
    assert.equal(added.rowState, DataRowState.Detached);
    assert.equal(table.rows.count, 0);

    const row = table.rows.add([2, 'B']);
    row.acceptChanges();
    assert.equal(row.rowState, DataRowState.Unchanged);
    assert.throws(() => row.get('name', 'original') && row.get('name', 'proposed'), VersionNotFoundError);

    row.set('name', 'B2');
    assert.equal(row.rowState, DataRowState.Modified);
    assert.equal(row.get('name', DataRowVersion.Original), 'B');
    assert.equal(row.hasVersion('original'), true);

    row.delete();
    assert.equal(row.rowState, DataRowState.Deleted);
    assert.throws(() => row.get('name'), DeletedRowInaccessibleError);
    assert.equal(row.get('name', 'original'), 'B');
    assert.equal(table.rows.find(2), null);
    assert.equal(table.select().length, 0);

    row.rejectChanges();
    assert.equal(row.rowState, DataRowState.Unchanged);
    assert.equal(row.get('name'), 'B');

    table.rows.remove(row);
    assert.equal(row.rowState, DataRowState.Detached);
    assert.equal(table.rows.count, 0);
});

test('DataRow: setAdded / setModified, row errors and itemArray', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.columns.add('name', 'string');
    const row = table.rows.add([1, 'A']);
    assert.throws(() => row.setModified(), Error);
    table.acceptChanges();
    row.setModified();
    assert.equal(row.rowState, DataRowState.Modified);
    row.rejectChanges();
    row.setAdded();
    assert.equal(row.rowState, DataRowState.Added);

    row.rowError = 'bad row';
    row.setColumnError('name', 'bad name');
    assert.equal(row.hasErrors, true);
    assert.equal(table.hasErrors, true);
    assert.deepEqual(row.getColumnsInError().map(c => c.columnName), ['name']);
    assert.equal(table.getErrors().length, 1);
    row.clearErrors();
    assert.equal(row.hasErrors, false);

    row.itemArray = [5, 'Z'];
    assert.equal(row.get('id'), 5);
    row.itemArray = [undefined, 'K'];
    assert.equal(row.get('id'), 5);
    assert.equal(row.get('name'), 'K');
});

test('Events: columnChanging can alter the proposed value, rowChanging can cancel', () => {
    const table = new DataTable('T');
    table.columns.add('name', 'string');
    const log = [];
    table.on('columnChanging', e => {
        log.push(`changing:${e.proposedValue}`);
        if (typeof e.proposedValue === 'string') e.proposedValue = e.proposedValue.trim();
    });
    table.on('columnChanged', e => log.push(`changed:${e.row.get('name')}`));
    table.on('rowChanged', e => log.push(`row:${e.action}`));
    table.on('tableNewRow', () => log.push('newRow'));

    const row = table.rows.add({ name: '  Mario  ' });
    assert.equal(row.get('name'), 'Mario');
    row.set('name', ' Luigi ');
    assert.equal(row.get('name'), 'Luigi');
    assert.ok(log.includes('newRow'));
    assert.ok(log.includes(`row:${DataRowAction.Add}`));
    assert.ok(log.includes(`row:${DataRowAction.Change}`));

    table.on('rowChanging', e => {
        if (e.action === DataRowAction.Change) throw new Error('vetoed');
    });
    assert.throws(() => row.set('name', 'Nope'), /vetoed/);
    assert.equal(row.get('name'), 'Luigi');
});

test('Events: rowDeleting/rowDeleted and tableClearing/tableCleared fire', () => {
    const table = new DataTable('T');
    table.columns.add('x', 'int32');
    table.rows.add([1]);
    table.rows.add([2]);
    table.acceptChanges();
    const log = [];
    table.on('rowDeleting', () => log.push('deleting'));
    table.on('rowDeleted', () => log.push('deleted'));
    table.on('tableClearing', () => log.push('clearing'));
    table.on('tableCleared', () => log.push('cleared'));
    table.rows[0].delete();
    table.clear();
    assert.deepEqual(log, ['deleting', 'deleted', 'clearing', 'cleared']);
    assert.equal(table.rows.count, 0);
});

test('BeginEdit / EndEdit commits once and a failed EndEdit keeps the edit open', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.columns.add('name', 'string');
    table.primaryKey = [table.columns.get('id')];
    table.rows.add([1, 'A']);
    const row = table.rows.add([2, 'B']);
    table.acceptChanges();

    let changes = 0;
    table.on('rowChanged', () => changes++);
    row.beginEdit();
    row.set('id', 1);
    row.set('name', 'B2');
    assert.equal(row.get('id', 'current'), 2);
    assert.throws(() => row.endEdit(), DuplicatePrimaryKeyError);
    assert.equal(row.isEditing, true);
    row.set('id', 3);
    row.endEdit();
    assert.equal(changes, 1);
    assert.equal(row.get('id'), 3);
    assert.equal(table.rows.find(3), row);
});

// ---------------------------------------------------------------------------
// Constraints & relations
// ---------------------------------------------------------------------------

test('Relations create unique + foreign key constraints by default and enforce them', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');
    const relation = ds.relations.get('CustomerOrders');

    assert.ok(relation.parentKeyConstraint instanceof UniqueConstraint);
    assert.ok(relation.childKeyConstraint instanceof ForeignKeyConstraint);
    assert.equal(orders.constraints.contains('CustomerOrders'), true);

    assert.throws(() => orders.rows.add([null, 99, 1]), InvalidConstraintError);

    const mario = customers.rows.find(1);
    assert.equal(mario.getChildRows('CustomerOrders').length, 2);
    assert.equal(orders.rows[0].getParentRow('CustomerOrders').get('Name'), 'Mario');
    assert.equal(customers.childRelations.length, 1);
    assert.equal(orders.parentRelations[0], relation);
});

test('ForeignKey rules: cascade update/delete, setNull and none', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');
    const fk = ds.relations.get('CustomerOrders').childKeyConstraint;

    customers.rows.find(1).set('Id', 10);
    assert.equal(orders.select('CustomerId = 10').length, 2);

    customers.rows.find(10).delete();
    assert.equal(orders.select('CustomerId = 10').length, 0);
    assert.equal(orders.select(null, null, DataViewRowState.Deleted).length, 2);

    fk.deleteRule = Rule.SetNull;
    customers.rows.find(2).delete();
    assert.equal(orders.select('CustomerId IS NULL').length, 1);

    fk.deleteRule = Rule.None;
    assert.throws(() => customers.rows.find(3).delete(), InvalidConstraintError);
    assert.equal(customers.rows.find(3).rowState, DataRowState.Unchanged);
});

test('AcceptRejectRule.Cascade propagates acceptChanges to child rows', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');
    ds.relations.get('CustomerOrders').childKeyConstraint.acceptRejectRule = AcceptRejectRule.Cascade;
    orders.rows[0].set('Total', 999);
    customers.rows.find(1).set('Name', 'Mario R');
    customers.rows.find(1).rejectChanges();
    assert.equal(orders.rows[0].get('Total'), 100);
});

test('EnforceConstraints = false allows temporary violations and validates when re-enabled', () => {
    const ds = createOrdersDataSet();
    const orders = ds.tables.get('Orders');
    ds.enforceConstraints = false;
    const orphan = orders.rows.add([null, 42, 1]);
    assert.throws(() => { ds.enforceConstraints = true; }, ConstraintException);
    assert.equal(ds.enforceConstraints, false);
    assert.ok(orphan.hasErrors);
    orphan.delete();
    ds.enforceConstraints = true;
    assert.equal(ds.enforceConstraints, true);
});

test('BeginLoadData / EndLoadData defers constraint checks', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.primaryKey = [table.columns.get('id')];
    table.beginLoadData();
    table.loadDataRow([1], true);
    table.loadDataRow([1], false);
    assert.equal(table.rows.count, 1);
    table.rows.add([2]);
    table.rows.add([2]);
    assert.throws(() => table.endLoadData(), DuplicatePrimaryKeyError);
});

test('Multi-column relations and DataRelation API', () => {
    const ds = new DataSet();
    assert.equal(ds.dataSetName, 'NewDataSet');
    const parent = ds.tables.add('P');
    parent.columns.add('a', 'int32');
    parent.columns.add('b', 'string');
    const child = ds.tables.add('C');
    child.columns.add('a', 'int32');
    child.columns.add('b', 'string');
    child.columns.add('v', 'int32');
    const rel = new DataRelation('PC', [parent.columns.get('a'), parent.columns.get('b')], [child.columns.get('a'), child.columns.get('b')]);
    ds.relations.add(rel);
    parent.rows.add([1, 'x']);
    child.rows.add([1, 'x', 10]);
    child.rows.add([1, 'x', 20]);
    assert.equal(parent.rows[0].getChildRows(rel).length, 2);
    assert.throws(() => child.rows.add([1, 'y', 30]), InvalidConstraintError);
    assert.throws(() => ds.tables.remove('P'), InvalidConstraintError);
    ds.relations.remove(rel);
    assert.equal(ds.relations.count, 0);
});

// ---------------------------------------------------------------------------
// Expressions, Select, Compute
// ---------------------------------------------------------------------------

test('Select supports the ADO.NET expression language, sort and row state filters', () => {
    const table = DataTable.fromObjects([
        { id: 1, name: 'Mario', age: 31, city: 'Roma' },
        { id: 2, name: 'Luca', age: 17, city: 'Milano' },
        { id: 3, name: 'Anna', age: 44, city: null },
        { id: 4, name: 'Marta', age: 28, city: 'Roma' }
    ], { tableName: 'P', primaryKey: 'id' });

    const names = rows => rows.map(r => r.get('name'));
    assert.deepEqual(names(table.select("name LIKE 'Ma*'", 'age DESC')), ['Mario', 'Marta']);
    assert.deepEqual(names(table.select("city IN ('Roma', 'Milano') AND age >= 18", 'name')), ['Mario', 'Marta']);
    assert.deepEqual(names(table.select('city IS NULL')), ['Anna']);
    assert.deepEqual(names(table.select("ISNULL(city, 'n/a') = 'n/a'")), ['Anna']);
    assert.deepEqual(names(table.select('age BETWEEN 20 AND 35', 'age')), ['Marta', 'Mario']);
    assert.deepEqual(names(table.select("NOT (city = 'Roma')")), ['Luca']);
    assert.deepEqual(names(table.select("LEN(name) = 4 AND SUBSTRING(name, 1, 1) = 'L'")), ['Luca']);
    assert.deepEqual(names(table.select("IIF(age > 30, 'old', 'young') = 'old'", 'name DESC')), ['Mario', 'Anna']);
    assert.deepEqual(names(table.select(null, 'city ASC, name')), ['Anna', 'Luca', 'Mario', 'Marta']);

    table.rows.find(2).delete();
    table.rows.find(1).set('age', 32);
    assert.deepEqual(table.select(null, null, DataViewRowState.Deleted).map(r => r.get('name', 'original')), ['Luca']);
    assert.deepEqual(names(table.select(null, null, DataViewRowState.ModifiedCurrent)), ['Mario']);
    assert.equal(table.select('age = 31', null, DataViewRowState.ModifiedOriginal).length, 1);
    assert.equal(table.select(null, null, 'CurrentRows').length, 3);

    assert.throws(() => table.select('age >'), ExpressionSyntaxError);
});

test('Compute aggregates with filters, and expression columns with Parent/Child references', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');

    assert.equal(orders.compute('Sum(Total)', null), 230);
    assert.equal(orders.compute('Count(OrderId)', 'Total > 20'), 3);
    assert.equal(orders.compute('Max(Total)', 'CustomerId = 1'), 100);
    assert.equal(orders.compute('Avg(Total)', 'CustomerId = 1'), 75);

    customers.columns.add('OrderTotal', 'decimal', 'Sum(Child.Total)');
    customers.columns.add('OrderCount', 'int32', 'Count(Child(CustomerOrders).OrderId)');
    orders.columns.add('CustomerName', 'string', 'Parent.Name');
    orders.columns.add('Vat', 'decimal', 'Total * 0.22');

    assert.equal(customers.rows.find(1).get('OrderTotal'), 150);
    assert.equal(customers.rows.find(1).OrderCount, 2);
    assert.equal(orders.rows[2].get('CustomerName'), 'Anna');
    assert.equal(orders.rows[0].get('Vat'), 22);

    orders.rows.add([null, 1, 25]);
    assert.equal(customers.rows.find(1).get('OrderTotal'), 175);
    assert.deepEqual(customers.select('OrderTotal > 60', 'OrderTotal DESC').map(r => r.get('Name')), ['Mario', 'Anna']);
});

test('DataExpression can be used standalone with custom functions', () => {
    assert.equal(DataExpression.evaluate("IIF(a > b, 'a', 'b')", { a: 1, b: 2 }), 'b');
    assert.equal(DataExpression.evaluate('CONVERT(x, System.Int32) + 1', { x: '41' }), 42);
    assert.equal(DataExpression.evaluate("TRIM(s) + '!'", { s: '  hi ' }), 'hi!');
    DataExpression.registerFunction('DOUBLE', v => v * 2);
    assert.equal(DataExpression.evaluate('DOUBLE(21)', {}), 42);
    const expr = new DataExpression('Price * Qty');
    assert.deepEqual([...expr.dependencies.columns].sort(), ['Price', 'Qty']);
});

// ---------------------------------------------------------------------------
// LoadDataRow / Load / LoadOption
// ---------------------------------------------------------------------------

test('LoadDataRow honors LoadOption semantics', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.columns.add('name', 'string');
    table.primaryKey = [table.columns.get('id')];

    const a = table.loadDataRow([1, 'A'], true);
    assert.equal(a.rowState, DataRowState.Unchanged);
    const b = table.loadDataRow([2, 'B'], false);
    assert.equal(b.rowState, DataRowState.Added);

    a.set('name', 'A-local');
    table.loadDataRow([1, 'A-db'], LoadOption.PreserveChanges);
    assert.equal(a.get('name'), 'A-local');
    assert.equal(a.get('name', 'original'), 'A-db');
    assert.equal(a.rowState, DataRowState.Modified);

    table.loadDataRow([1, 'A-db2'], LoadOption.OverwriteChanges);
    assert.equal(a.get('name'), 'A-db2');
    assert.equal(a.rowState, DataRowState.Unchanged);

    table.loadDataRow([1, 'A-db2'], LoadOption.Upsert);
    assert.equal(a.rowState, DataRowState.Unchanged);
    table.loadDataRow([1, 'A-up'], LoadOption.Upsert);
    assert.equal(a.rowState, DataRowState.Modified);

    table.loadDataRow([2, 'B-db'], LoadOption.PreserveChanges);
    assert.equal(b.rowState, DataRowState.Modified);
    assert.equal(b.get('name'), 'B');
    assert.equal(b.get('name', 'original'), 'B-db');
});

test('Load from a DataTableReader creates the schema and handles multiple result sets', () => {
    const ds = createOrdersDataSet();
    const reader = ds.createDataReader();
    assert.equal(reader.fieldCount, 3);
    assert.equal(reader.read(), true);
    assert.equal(reader.getName(1), 'Name');
    assert.equal(reader.getString(1), 'Mario');
    assert.equal(reader.getInt32(reader.getOrdinal('Id')), 1);
    assert.equal(reader.item('Country'), 'IT');
    const schema = reader.getSchemaTable();
    assert.equal(schema.rows.count, 3);
    assert.equal(schema.rows[0].get('IsKey'), true);
    reader.close();
    assert.throws(() => reader.read());

    const copy = new DataSet('Copy');
    copy.load(ds.createDataReader(), LoadOption.OverwriteChanges, 'Customers', 'Orders');
    assert.equal(copy.tables.get('Customers').rows.count, 3);
    assert.equal(copy.tables.get('Orders').rows.count, 4);
    assert.deepEqual(copy.tables.get('Customers').getPrimaryKey(), ['Id']);
    assert.equal(copy.tables.get('Orders').rows[0].rowState, DataRowState.Unchanged);

    const fromObjects = new DataTable();
    fromObjects.load([{ a: 1, b: 'x' }, { a: 2, b: 'y' }]);
    assert.equal(fromObjects.rows.count, 2);
    assert.deepEqual([...new DataTableReader([fromObjects])].map(r => r.b), ['x', 'y']);
});

// ---------------------------------------------------------------------------
// Copy / Clone / GetChanges / ImportRow / Merge
// ---------------------------------------------------------------------------

test('ImportRow keeps row state and versions; GetChanges on a DataSet includes parent rows', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');
    orders.rows.add([null, 3, 5]);

    const changes = ds.getChanges();
    assert.equal(changes.tables.get('Orders').rows.count, 1);
    assert.equal(changes.tables.get('Customers').rows.count, 1);
    assert.equal(changes.tables.get('Customers').rows[0].get('Name'), 'John');
    assert.equal(changes.relations.count, 1);
    assert.equal(ds.getChanges(DataRowState.Deleted), null);

    customers.rows.find(1).set('Name', 'M');
    const target = customers.clone();
    const imported = target.importRow(customers.rows.find(1));
    assert.equal(imported.rowState, DataRowState.Modified);
    assert.equal(imported.get('Name', 'original'), 'Mario');

    const dsCopy = ds.copy();
    assert.equal(dsCopy.tables.get('Orders').rows.count, 5);
    assert.equal(dsCopy.relations.get('CustomerOrders').childTable, dsCopy.tables.get('Orders'));
    assert.equal(ds.clone().tables.get('Orders').rows.count, 0);
});

test('DataSet.merge supports rows arrays and mergeFailed on schema conflicts', () => {
    const ds = createOrdersDataSet();
    const other = ds.copy();
    other.tables.get('Customers').rows.find(1).set('Name', 'Mario Merged');
    ds.merge(other.tables.get('Customers').getChangedRows());
    assert.equal(ds.tables.get('Customers').rows.find(1).get('Name'), 'Mario Merged');

    const conflicting = new DataTable('Customers');
    conflicting.columns.add('Id', 'int32');
    conflicting.columns.add('Name', 'boolean');
    conflicting.primaryKey = [conflicting.columns.get('Id')];
    const failures = [];
    ds.on('mergeFailed', e => failures.push(e.conflict));
    ds.merge(conflicting, false, MissingSchemaAction.Add);
    assert.equal(failures.length, 1);
});

// ---------------------------------------------------------------------------
// DataView / DataRowView
// ---------------------------------------------------------------------------

test('DataView: rowFilter/sort/rowStateFilter properties, DataRowView access and find', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const view = new DataView(customers, "Country = 'IT'", 'Name ASC', DataViewRowState.CurrentRows);

    assert.equal(view.count, 2);
    assert.equal(view.sort, 'Name ASC');
    assert.equal(view.rowFilter, "Country = 'IT'");
    const first = view.get(0);
    assert.ok(first instanceof DataRowView);
    assert.equal(first.get('Name'), 'Anna');
    assert.equal(first.Name, 'Anna');
    assert.equal(view.find('Mario'), 1);
    assert.equal(view.findRows('Mario')[0].row, customers.rows.find(1));

    customers.rows.add([4, 'Bruno', 'IT']);
    assert.equal(view.count, 3);
    assert.deepEqual([...view].map(r => r.Name), ['Anna', 'Bruno', 'Mario']);

    view.rowFilter = '';
    view.sort = 'Id DESC';
    assert.equal(view.get(0).get('Id'), 4);

    customers.rows.find(3).delete();
    view.rowStateFilter = DataViewRowState.Deleted;
    assert.equal(view.count, 1);
    assert.equal(view.get(0).get('Name'), 'John');
    assert.equal(view.get(0).rowVersion, 'original');

    view.rowStateFilter = DataViewRowState.CurrentRows;
    view.applyDefaultSort = true;
    view.sort = '';
    assert.equal(view.sort, 'Id ASC');
});

test('DataView: addNew / cancelEdit / endEdit, toTable(distinct) and listChanged', () => {
    const table = new DataTable('T');
    table.columns.add('id', 'int32');
    table.columns.add('city', 'string');
    table.rows.add([1, 'Roma']);
    table.rows.add([2, 'Roma']);
    table.rows.add([3, 'Milano']);
    const view = table.defaultView;
    assert.equal(table.defaultView, view);

    const events = [];
    view.on('listChanged', e => events.push(e.listChangedType));

    const draft = view.addNew();
    draft.set('id', 4);
    assert.equal(draft.isNew, true);
    assert.equal(view.count, 4);
    draft.cancelEdit();
    assert.equal(view.count, 3);
    assert.equal(table.rows.count, 3);

    const added = view.addNew();
    added.set('id', 5);
    added.set('city', 'Napoli');
    added.endEdit();
    assert.equal(table.rows.count, 4);
    assert.ok(events.length >= 3);

    const cities = view.toTable(true, 'city');
    assert.deepEqual(cities.rows.map(r => r.get('city')), ['Roma', 'Milano', 'Napoli']);
    assert.equal(cities.rows[0].rowState, DataRowState.Added);
    assert.equal(view.toTable('Copy').tableName, 'Copy');

    view.allowDelete = false;
    assert.throws(() => view.delete(0));
});

test('DataRowView.createChildView navigates relations', () => {
    const ds = createOrdersDataSet();
    const view = ds.tables.get('Customers').defaultView;
    view.sort = 'Id';
    const childView = view.get(0).createChildView('CustomerOrders');
    assert.equal(childView.count, 2);
    ds.tables.get('Orders').rows.add([null, 1, 1]);
    assert.equal(childView.count, 3);
});

// ---------------------------------------------------------------------------
// LINQ to DataSet
// ---------------------------------------------------------------------------

test('Enumerable: LINQ to DataSet operators, copyToDataTable and asDataView', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    const orders = ds.tables.get('Orders');

    const italians = customers.asEnumerable()
        .where(r => r.field('Country') === 'IT')
        .orderByDescending(r => r.field('Name'))
        .select(r => r.field('Name'))
        .toArray();
    assert.deepEqual(italians, ['Mario', 'Anna']);

    const totals = orders.asEnumerable()
        .groupBy('CustomerId')
        .select(g => ({ customer: g.key, total: g.sum(r => r.field('Total')), count: g.count() }))
        .orderBy(x => x.customer)
        .toArray();
    assert.deepEqual(totals, [
        { customer: 1, total: 150, count: 2 },
        { customer: 2, total: 70, count: 1 },
        { customer: 3, total: 10, count: 1 }
    ]);

    const joined = customers.asEnumerable()
        .join(orders.asEnumerable(), c => c.field('Id'), o => o.field('CustomerId'), (c, o) => `${c.Name}:${o.Total}`)
        .toArray();
    assert.equal(joined.length, 4);
    assert.equal(Enumerable.range(1, 5).where(n => n % 2).sum(), 9);
    assert.equal(Enumerable.from([3, 1, 2]).orderBy(x => x).thenBy(x => x).first(), 1);
    assert.equal(Enumerable.from([1, 2, 2, 3]).distinct().count(), 3);
    assert.deepEqual(Enumerable.from([1, 2, 3]).except([2]).toArray(), [1, 3]);
    assert.equal(Enumerable.from([]).firstOrDefault(), null);

    const big = orders.asEnumerable().where(o => o.field('Total') >= 50).copyToDataTable();
    assert.equal(big.rows.count, 3);
    assert.equal(big.rows[0].rowState, DataRowState.Unchanged);
    assert.deepEqual(big.getPrimaryKey(), ['OrderId']);

    const view = orders.asEnumerable().where(o => o.field('CustomerId') === 1).orderBy(o => o.field('Total')).asDataView();
    assert.deepEqual([...view].map(v => v.Total), [50, 100]);
});

// ---------------------------------------------------------------------------
// XML
// ---------------------------------------------------------------------------

test('WriteXml / ReadXml round-trip with inline schema', () => {
    const ds = createOrdersDataSet();
    ds.tables.get('Customers').columns.add('Since', 'date');
    ds.tables.get('Customers').rows.find(1).set('Since', new Date('2020-01-02T03:04:05.000Z'));
    ds.acceptChanges();

    const xml = ds.writeXml(undefined, XmlWriteMode.WriteSchema);
    assert.match(xml, /<xs:schema/);
    assert.match(xml, /<Shop>/);
    assert.match(xml, /<Name>Mario<\/Name>/);

    const copy = new DataSet();
    const mode = copy.readXml(xml);
    assert.equal(mode, XmlReadMode.ReadSchema);
    assert.equal(copy.dataSetName, 'Shop');
    const customers = copy.tables.get('Customers');
    assert.deepEqual(customers.getPrimaryKey(), ['Id']);
    assert.equal(customers.columns.get('Id').dataType, 'int32');
    assert.equal(customers.rows.count, 3);
    assert.equal(customers.rows.find(1).get('Since').toISOString(), '2020-01-02T03:04:05.000Z');
    assert.equal(copy.tables.get('Orders').columns.get('OrderId').autoIncrement, true);
    assert.equal(copy.relations.get('CustomerOrders').childKeyConstraint !== null, true);
    assert.equal(customers.rows[0].rowState, DataRowState.Added);
});

test('DiffGram round-trip preserves row states, original values and errors', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    customers.rows.find(1).set('Name', 'Mario 2');
    customers.rows.find(3).delete();
    customers.rows.add([9, 'New', 'FR']);
    customers.rows.find(2).rowError = 'check me';

    const diffgram = ds.writeXml(undefined, XmlWriteMode.DiffGram);
    assert.match(diffgram, /diffgr:hasChanges="modified"/);
    assert.match(diffgram, /<diffgr:before>/);

    const copy = ds.clone();
    copy.readXml(diffgram, XmlReadMode.DiffGram);
    const target = copy.tables.get('Customers');
    assert.equal(target.rows.find(1).rowState, DataRowState.Modified);
    assert.equal(target.rows.find(1).get('Name', 'original'), 'Mario');
    assert.equal(target.rows.find(9).rowState, DataRowState.Added);
    assert.equal(target.select(null, null, DataViewRowState.Deleted).length, 1);
    assert.equal(target.rows.find(2).rowError, 'check me');
    assert.equal(copy.tables.get('Orders').rows.count, 4);
});

test('ReadXml infers schema (including nested tables) when none is available', () => {
    const xml = `<?xml version="1.0"?>
<Library>
  <Book id="1">
    <Title>Dune</Title>
    <Author>Herbert</Author>
    <Review><Score>5</Score></Review>
    <Review><Score>4</Score></Review>
  </Book>
  <Book id="2"><Title>Emma</Title></Book>
</Library>`;
    const ds = new DataSet();
    assert.equal(ds.readXml(xml), XmlReadMode.InferSchema);
    assert.equal(ds.dataSetName, 'Library');
    const books = ds.tables.get('Book');
    assert.equal(books.rows.count, 2);
    assert.equal(books.rows[0].get('Title'), 'Dune');
    assert.equal(books.rows[0].get('id'), '1');
    assert.equal(books.rows[1].get('Author'), null);
    const reviews = ds.tables.get('Review');
    assert.equal(reviews.rows.count, 2);
    assert.equal(books.rows[0].getChildRows(ds.relations[0]).length, 2);
});

test('DataTable.writeXml/readXml and XSD for a standalone table', () => {
    const table = new DataTable('Item');
    table.columns.add('Code', 'string').maxLength = 10;
    table.columns.add('Qty', 'int32');
    table.columns.add('Note', 'string').columnMapping = 'Attribute';
    table.primaryKey = [table.columns.get('Code')];
    table.rows.add(['A&B', 3, 'x<y']);

    const xml = table.writeXml(XmlWriteMode.WriteSchema);
    assert.match(xml, /<DocumentElement>/);
    assert.match(xml, /Note="x&lt;y"/);
    assert.match(xml, /<Code>A&amp;B<\/Code>/);

    const copy = new DataTable();
    copy.readXml(xml);
    assert.equal(copy.tableName, 'Item');
    assert.equal(copy.columns.get('Code').maxLength, 10);
    assert.equal(copy.rows[0].get('Note'), 'x<y');
    assert.equal(copy.rows[0].get('Qty'), 3);

    const schemaOnly = new DataTable();
    schemaOnly.readXmlSchema(table.writeXmlSchema());
    assert.deepEqual(schemaOnly.columns.toArray().map(c => c.columnName), ['Code', 'Qty', 'Note']);
    assert.deepEqual(schemaOnly.getPrimaryKey(), ['Code']);
});

// ---------------------------------------------------------------------------
// Serialization
// ---------------------------------------------------------------------------

test('JSON serialize/deserialize keeps exact types, versions and multi-column relations', () => {
    const ds = createOrdersDataSet();
    const customers = ds.tables.get('Customers');
    customers.columns.add('Big', 'bigint');
    customers.columns.add('Blob', 'buffer');
    customers.rows.find(1).set('Big', 12345678901234567890n);
    customers.rows.find(1).set('Blob', Buffer.from('hi'));
    customers.rows.find(2).delete();
    ds.relations.get('CustomerOrders').childKeyConstraint.deleteRule = Rule.SetNull;

    const restored = DataSet.deserialize(ds.serialize());
    const c = restored.tables.get('Customers');
    assert.equal(c.rows.find(1).get('Big'), 12345678901234567890n);
    assert.equal(c.rows.find(1).get('Blob').toString(), 'hi');
    assert.equal(c.rows.find(1).rowState, DataRowState.Modified);
    assert.equal(c.select(null, null, DataViewRowState.Deleted).length, 1);
    assert.equal(restored.relations.get('CustomerOrders').childKeyConstraint.deleteRule, Rule.SetNull);
    assert.equal(restored.tables.get('Orders').columns.get('OrderId').autoIncrement, true);
});

test('Enums expose .NET names and DataViewRowState flags combine', () => {
    assert.equal(DataRowState.Added, 'ADDED');
    assert.equal(DataViewRowState.CurrentRows, DataViewRowState.Unchanged | DataViewRowState.Added | DataViewRowState.ModifiedCurrent);
    assert.equal(DataViewRowState.normalize('Added|Deleted'), DataViewRowState.Added | DataViewRowState.Deleted);
    assert.equal(Rule.normalize('cascade'), Rule.Cascade);
});

test('Detached rows: newRow values, RowNotInTable on accept, and rows.add validation', () => {
    const table = new DataTable('T');
    table.columns.add('a', 'int32', { defaultValue: 7 });
    const row = table.newRow();
    assert.equal(row.rowState, DataRowState.Detached);
    assert.equal(row.get('a'), 7);
    assert.throws(() => row.acceptChanges(), RowNotInTableError);
    table.rows.add(row);
    assert.throws(() => table.rows.add(row));
    const other = new DataTable('O');
    other.columns.add('a', 'int32');
    assert.throws(() => other.rows.add(row));
});
