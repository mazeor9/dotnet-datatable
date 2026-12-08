# dotnet-datatable

A faithful port of .NET **System.Data** to JavaScript and Node.js. It includes `DataTable`, `DataRow`, `DataColumn`, `DataView`, `DataRowView`, `DataSet`, `DataRelation`, constraints and the ADO.NET expression language. It also covers row states and row versions, `LoadOption`, `Merge`, `GetChanges`, XML/XSD/DiffGram serialization, `DataTableReader` and LINQ to DataSet. There are no runtime dependencies.

If you know ADO.NET you already know this library: the class names, members, state machine, events and exceptions follow System.Data (.NET Framework and .NET Core / .NET 5+). Members use camelCase.

<div align="center">
  <p>
    <a href="https://www.npmjs.com/package/dotnet-datatable">
      <img src="https://img.shields.io/npm/v/dotnet-datatable.svg?logo=npm&style=for-the-badge&color=CB3837" alt="NPM Version" />
    </a>
    <a href="https://www.npmjs.com/package/dotnet-datatable">
      <img src="https://img.shields.io/npm/dt/dotnet-datatable.svg?style=for-the-badge&color=CB3837" alt="NPM Downloads" />
    </a>
    <a href="https://github.com/mazeor9/dotnet-datatable/releases/latest">
      <img src="https://img.shields.io/github/v/release/mazeor9/dotnet-datatable?style=for-the-badge&color=green" alt="GitHub Release" />
    </a>
    <a href="https://github.com/mazeor9/dotnet-datatable/blob/main/LICENSE">
      <img src="https://img.shields.io/github/license/mazeor9/dotnet-datatable?style=for-the-badge&color=blue" alt="License" />
    </a>
    <a href="https://github.com/mazeor9/dotnet-datatable">
      <img src="https://img.shields.io/github/stars/mazeor9/dotnet-datatable?style=for-the-badge&color=yellow" alt="GitHub Stars" />
    </a>
    <a href="https://bundlephobia.com/package/dotnet-datatable">
      <img src="https://img.shields.io/bundlephobia/minzip/dotnet-datatable?style=for-the-badge&color=orange" alt="Bundle Size" />
    </a>
  </p>
</div>

## Table of Contents

- [What's new in 3.0](#whats-new-in-30)
- [Installation](#installation)
- [Quick start](#quick-start)
- [C# → JavaScript cheat sheet](#c--javascript-cheat-sheet)
- [DataColumn](#datacolumn)
- [DataRow: states, versions and editing](#datarow-states-versions-and-editing)
- [Constraints](#constraints)
- [Events](#events)
- [Expressions: Select, Compute and computed columns](#expressions-select-compute-and-computed-columns)
- [DataView and DataRowView](#dataview-and-datarowview)
- [DataSet and DataRelation](#dataset-and-datarelation)
- [Loading data: Load, LoadOption, LoadDataRow, DataTableReader](#loading-data-load-loadoption-loaddatarow-datatablereader)
- [Merge, GetChanges, Copy and Clone](#merge-getchanges-copy-and-clone)
- [XML, XSD and DiffGram](#xml-xsd-and-diffgram)
- [LINQ to DataSet](#linq-to-dataset)
- [Database results](#database-results)
- [Change sets and sync](#change-sets-and-sync)
- [JSON serialization](#json-serialization)
- [Debugging](#debugging)
- [TypeScript](#typescript)
- [Errors](#errors)
- [Extensions beyond System.Data](#extensions-beyond-systemdata)
- [Migrating from 2.x](#migrating-from-2x)
- [Differences from .NET](#differences-from-net)

## What's new in 3.0

Version 3 is a full rewrite around the real System.Data model:

- **Row versions.** Every row has Original, Current and Proposed versions. `RowState` is derived from them exactly as in .NET (Detached → Added → Unchanged → Modified → Deleted). Calling `delete()` on an Added row detaches it, and reading a Deleted row's current version throws `DeletedRowInaccessibleException`.
- **Constraints.** `UniqueConstraint`, `ForeignKeyConstraint` (with `Rule.Cascade / SetNull / SetDefault / None`, `AcceptRejectRule`), `ConstraintCollection`, `DataSet.enforceConstraints`, and `beginLoadData` / `endLoadData`.
- **ADO.NET expression language.** Used by `DataColumn.expression`, `select()`, `compute()` and `DataView.rowFilter`. It supports `Parent(...)` / `Child(...)` references, aggregates, `LIKE`, `IN`, `IIF`, `CONVERT` and more.
- **DataSet.** `tables` is a `DataTableCollection`, `relations` is a `DataRelationCollection`, relations create constraints, nested relations are supported, and so are `getChanges`, `merge` with `preserveChanges` and `MissingSchemaAction`, and `mergeFailed`.
- **Loading.** `load(reader, LoadOption)`, `loadDataRow`, `DataTableReader` / `createDataReader` (an `IDataReader` with typed getters and `getSchemaTable`).
- **Events.** `columnChanging/Changed`, `rowChanging/Changed`, `rowDeleting/Deleted`, `tableNewRow`, `tableClearing/Cleared`, `collectionChanged`, `listChanged`, `mergeFailed`, `initialized`.
- **DataView.** It is backed by `DataRowView` and supports `rowStateFilter` (`DataViewRowState`), `find` / `findRows`, `addNew`, `toTable(distinct, ...columns)`, `createChildView` and `listChanged`.
- **XML.** `writeXml` / `readXml` with `XmlWriteMode` (IgnoreSchema, WriteSchema, DiffGram) and `XmlReadMode` (Auto, ReadSchema, IgnoreSchema, InferSchema, DiffGram), and `writeXmlSchema` / `readXmlSchema` (XSD with `msdata` annotations).
- **LINQ to DataSet.** `asEnumerable()` returns a lazy `Enumerable` with the LINQ operators, `field<T>()`, `copyToDataTable()` and `asDataView()`.
- **TypeScript.** The declarations were rewritten, with generic typed rows and every enum and exception.

Version 3 has breaking changes. See [Migrating from 2.x](#migrating-from-2x).

## Installation

```bash
npm install dotnet-datatable
```

It requires Node.js 18 or later and ships as CommonJS. ESM `import` works through Node's CommonJS interop.

## Quick start

```javascript
const { DataTable, DataRowState } = require('dotnet-datatable');

const table = new DataTable('Customers');
const id = table.columns.add('Id', 'int32');
id.autoIncrement = true;
id.autoIncrementSeed = 1;
table.columns.add('Name', 'string');
table.columns.add('Credit', 'decimal');
table.primaryKey = [id];

const row = table.newRow();          // Detached
row.set('Name', 'Ann');
row.set('Credit', 120);
table.rows.add(row);                 // Added, Id = 1

table.rows.add([null, 'Bob', 80]);   // positional values (Id auto-generated)
table.acceptChanges();               // every row becomes Unchanged

const bob = table.rows.find(2);
bob.set('Credit', 95);
console.log(bob.rowState);                          // 'MODIFIED'
console.log(bob.get('Credit', 'original'));         // 80
console.log(table.compute('SUM(Credit)', ''));      // 215
console.log(table.select('Credit > 100').map(r => r.get('Name'))); // ['Ann']
console.log(bob.rowState === DataRowState.Modified); // true
```

## C# → JavaScript cheat sheet

| C# (System.Data) | JavaScript |
|---|---|
| `new DataTable("T")` | `new DataTable('T')` |
| `table.Columns.Add("Id", typeof(int))` | `table.columns.add('Id', 'int32')` (`'int'`, `'System.Int32'`, `Number` also work) |
| `table.PrimaryKey = new[] { col }` | `table.primaryKey = [col]` |
| `var r = table.NewRow(); r["Name"] = "x";` | `const r = table.newRow(); r.set('Name', 'x');` (or `r.Name = 'x'`) |
| `table.Rows.Add(r)` / `table.Rows.Add(1, "x")` | `table.rows.add(r)` / `table.rows.add([1, 'x'])` |
| `table.Rows[0]["Name"]` | `table.rows[0].get('Name')` |
| `r["Name", DataRowVersion.Original]` | `r.get('Name', DataRowVersion.Original)` |
| `r.Field<int>("Id")` | `r.field('Id')` |
| `r.IsNull("Name")` | `r.isNull('Name')` |
| `DBNull.Value` | `null` (also `DBNull.Value`) |
| `table.Rows.Find(key)` | `table.rows.find(key)` |
| `table.Select("A > 1", "B DESC")` | `table.select('A > 1', 'B DESC')` |
| `table.Compute("SUM(A)", "")` | `table.compute('SUM(A)', '')` |
| `table.GetChanges(DataRowState.Added)` | `table.getChanges(DataRowState.Added)` |
| `ds.Tables["T"]` | `ds.tables.get('T')` |
| `ds.Relations.Add("R", parentCol, childCol)` | `ds.relations.add('R', parentCol, childCol)` |
| `row.GetChildRows("R")` | `row.getChildRows('R')` |
| `table.RowChanged += handler` | `table.on('rowChanged', handler)` |
| `new DataView(t, "A > 1", "B", DataViewRowState.CurrentRows)` | `new DataView(t, 'A > 1', 'B', DataViewRowState.CurrentRows)` |
| `table.AsEnumerable().Where(...)` | `table.asEnumerable().where(...)` |
| `catch (ConstraintException)` | `catch (e) { if (e instanceof ConstraintException) ... }` |

## DataColumn

```javascript
const { DataTable, DataColumn, MappingType } = require('dotnet-datatable');

const orders = new DataTable('Orders');

const id = orders.columns.add('OrderId', 'int32');
id.autoIncrement = true;
id.autoIncrementSeed = -1;    // the classic ADO.NET "negative temporary keys" pattern
id.autoIncrementStep = -1;
id.readOnly = true;

orders.columns.add('Code', 'string', { maxLength: 10, unique: true, allowDBNull: false });
orders.columns.add('Qty', 'int32', { defaultValue: 1 });
orders.columns.add('Price', 'decimal');
orders.columns.add('Created', 'date');

// Computed column (ADO.NET expression). Computed columns are read-only.
orders.columns.add(new DataColumn('Total', 'decimal', 'Qty * Price'));

// Other column properties
const notes = orders.columns.add('Notes');   // 'string' by default
notes.caption = 'Internal notes';
notes.columnMapping = MappingType.Attribute; // XML mapping
notes.setOrdinal(1);                         // move the column
notes.extendedProperties.set('uiHint', 'textarea');

const row = orders.rows.add({ Code: 'A1', Price: 9.5 });
console.log(row.get('OrderId'), row.get('Qty'), row.get('Total')); // -1 1 9.5
```

**Types.** The canonical type names are `string`, `char`, `guid`, `number` (Double), `single`, `decimal`, `integer`, `byte`, `sbyte`, `int16`, `int32`, `uint16`, `uint32`, `bigint` (Int64), `uint64`, `boolean`, `date` (DateTime), `timespan`, `json`, `object`, `array`, `buffer` (byte[]) and `any`. Many aliases are accepted:
- .NET names: `'System.Int32'`, `'Int64'`, `'DateTime'`, `'Guid'`
- C# keywords: `'int'`, `'long'`, `'bool'`
- SQL types: `'nvarchar'`, `'bit'`, `'datetime2'`, `'uniqueidentifier'`
- JavaScript constructors: `Number`, `String`, `Date`, `Boolean`, `BigInt`

Assigned values are converted to the column type, and an invalid value throws `ArgumentException`-like `TypeMismatchError`. A column's `dataType` can change only while the table has no rows, as in .NET.

## DataRow: states, versions and editing

Each row keeps an **Original** record (the last accepted values), a **Current** record and, while it is being edited, a **Proposed** record. `rowState` is derived from these records:

| Action | Original | Current | RowState |
|---|---|---|---|
| `newRow()` | — | — | `DETACHED` |
| `rows.add(row)` | — | ✓ | `ADDED` |
| `acceptChanges()` | ✓ | ✓ (same) | `UNCHANGED` |
| `row.set(...)` | ✓ | ✓ (changed) | `MODIFIED` |
| `row.delete()` | ✓ | — | `DELETED` |
| `delete()` on an Added row | — | — | `DETACHED` (removed) |

```javascript
const { DataTable, DataRowVersion, DeletedRowInaccessibleException } = require('dotnet-datatable');

const t = new DataTable('People');
t.columns.add('Id', 'int32');
t.columns.add('Name');
t.primaryKey = [t.columns.get('Id')];
t.rows.add([1, 'Ann']);
t.rows.add([2, 'Bob']);
t.acceptChanges();

const ann = t.rows.find(1);

// BeginEdit / EndEdit / CancelEdit
ann.beginEdit();
ann.set('Name', 'Anna');
console.log(ann.get('Name', DataRowVersion.Proposed)); // 'Anna'
console.log(ann.get('Name', DataRowVersion.Current));  // 'Ann'
ann.endEdit();
console.log(ann.rowState, ann.hasVersion('original')); // 'MODIFIED' true

ann.rejectChanges();                                   // back to 'Ann', UNCHANGED

const bob = t.rows.find(2);
bob.delete();
console.log(bob.rowState);                             // 'DELETED'
console.log(bob.get('Name', 'original'));              // 'Bob'
try {
    bob.get('Name');
} catch (e) {
    console.log(e instanceof DeletedRowInaccessibleException); // true
}
t.rejectChanges();                                     // Bob is back

// Explicit state changes (only allowed on Unchanged rows)
ann.setModified();
bob.setAdded();

// Row and column errors
ann.rowError = 'Check this customer';
ann.setColumnError('Name', 'Too short');
console.log(t.hasErrors, ann.getColumnsInError().map(c => c.columnName)); // true ['Name']
ann.clearErrors();

// Values as an array (DataRow.ItemArray)
console.log(ann.itemArray); // [1, 'Ann']
```

Typed accessors are installed for every column, so `row.Name` reads the value and `row.Name = 'x'` calls `row.set('Name', 'x')`. Use `get` / `set` when a column name collides with a `DataRow` member such as `delete` or `table`.

## Constraints

```javascript
const {
    DataSet, UniqueConstraint, ForeignKeyConstraint, Rule, AcceptRejectRule, ConstraintException
} = require('dotnet-datatable');

const ds = new DataSet('Shop');
const customers = ds.tables.add('Customers');
customers.columns.add('Id', 'int32');
customers.columns.add('Email');
customers.primaryKey = [customers.columns.get('Id')];          // creates the PK UniqueConstraint
customers.constraints.add(new UniqueConstraint('UQ_Email', customers.columns.get('Email')));

const orders = ds.tables.add('Orders');
orders.columns.add('Id', 'int32');
orders.columns.add('CustomerId', 'int32');

const fk = new ForeignKeyConstraint('FK_Orders_Customers',
    customers.columns.get('Id'), orders.columns.get('CustomerId'));
fk.deleteRule = Rule.Cascade;      // Cascade | SetNull | SetDefault | None
fk.updateRule = Rule.Cascade;
fk.acceptRejectRule = AcceptRejectRule.None;
orders.constraints.add(fk);

customers.rows.add([1, 'ann@example.com']);
orders.rows.add([10, 1]);

try {
    orders.rows.add([11, 99]);     // the parent row does not exist
} catch (e) {
    console.log(e instanceof ConstraintException); // true
}

customers.rows.find(1).set('Id', 5);   // cascades to Orders.CustomerId
console.log(orders.rows[0].get('CustomerId')); // 5

// Bulk loading with constraints suspended (DataTable.BeginLoadData)
orders.beginLoadData();
orders.loadDataRow([12, 5], true);
orders.endLoadData();                  // validates everything at the end

// Turning enforcement off and on again validates all rows
ds.enforceConstraints = false;
orders.rows.add([13, 404]);
try {
    ds.enforceConstraints = true;
} catch (e) {
    console.log(e.name, orders.rows[orders.rows.count - 1].hasErrors); // ConstraintViolationError true
}
```

## Events

```javascript
const { DataTable, DataRowAction } = require('dotnet-datatable');

const t = new DataTable('Products');
t.columns.add('Name');
t.columns.add('Price', 'decimal');

t.on('columnChanging', e => {
    if (e.column.columnName === 'Price' && e.proposedValue < 0) {
        e.proposedValue = 0;                     // handlers can change the value
    }
});
t.on('columnChanged', e => console.log('changed', e.columnName, e.proposedValue));
t.on('rowChanged', e => console.log('row', e.action));       // DataRowAction
t.on('rowDeleting', e => console.log('deleting', e.row.get('Name')));
t.on('tableNewRow', e => e.row.set('Price', 1));             // defaults for new rows

const row = t.newRow();
row.set('Name', 'Pen');
t.rows.add(row);                // row Add
row.set('Price', -5);           // row Change, then: changed Price 0 (same order as .NET)
console.log(row.get('Price'));  // 0
t.acceptChanges();              // row Commit
row.delete();                   // deleting Pen
console.log(DataRowAction.Rollback); // 'Rollback'
```

Other events:
- On a DataTable: `rowChanging`, `rowDeleted`, `tableClearing`, `tableCleared`, `initialized` (after `endInit`) and `mergeFailed`.
- On the column, constraint, table and relation collections: `collectionChanging` and `collectionChanged`.
- On a DataView: `listChanged`.
- On a DataSet: `mergeFailed`.

## Expressions: Select, Compute and computed columns

The ADO.NET expression syntax (`DataColumn.Expression`) is implemented by a real parser. The same engine powers `select`, `compute`, `DataView.rowFilter` and computed columns.

| Category | Supported |
|---|---|
| Literals | `123`, `1.5`, `'text'` (`''` escapes a quote), `#2024-01-31#`, `true`, `false`, `null` |
| Columns | `Name`, `[Unit Price]`, `` `Order Date` `` |
| Operators | `+ - * / %`, `=`, `<>`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `LIKE` (`*` / `%` wildcards), `IN (...)`, `IS NULL`, `IS NOT NULL`, `BETWEEN ... AND ...` |
| Functions | `LEN`, `ISNULL`, `IIF`, `TRIM`, `SUBSTRING`, `CONVERT`, plus `LTRIM`, `RTRIM`, `UPPER`, `LOWER`, `REPLACE`, `LEFT`, `RIGHT`, `CONCAT`, `COALESCE`, `NULLIF`, `ABS`, `ROUND`, `CEILING`, `FLOOR`, `POWER`, `SQRT`, `SIGN`, `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `NOW`, `TODAY`, `STARTSWITH`, `ENDSWITH`, `CONTAINS`, `INDEXOF` |
| Aggregates | `SUM`, `AVG`, `MIN`, `MAX`, `COUNT`, `STDEV`, `VAR` |
| Relations | `Parent.Col`, `Parent(RelationName).Col`, `SUM(Child.Col)`, `COUNT(Child(RelationName).Id)` |

```javascript
const { DataSet, DataColumn, DataExpression } = require('dotnet-datatable');

const ds = new DataSet();
const customers = ds.tables.add('Customers');
customers.columns.add('Id', 'int32');
customers.columns.add('Name');
const orders = ds.tables.add('Orders');
orders.columns.add('CustomerId', 'int32');
orders.columns.add('Amount', 'decimal');
ds.relations.add('CustOrders', customers.columns.get('Id'), orders.columns.get('CustomerId'));

customers.rows.add([1, 'Ann']);
customers.rows.add([2, 'Bob']);
orders.rows.add([1, 100]);
orders.rows.add([1, 50]);
orders.rows.add([2, 20]);

customers.columns.add(new DataColumn('OrderTotal', 'decimal', 'SUM(Child.Amount)'));
orders.columns.add(new DataColumn('CustomerName', 'string', 'Parent.Name'));

console.log(customers.rows[0].get('OrderTotal'));                     // 150
console.log(orders.rows[2].get('CustomerName'));                      // 'Bob'
console.log(orders.compute('AVG(Amount)', 'CustomerId = 1'));         // 75
console.log(customers.select("Name LIKE 'A*' OR OrderTotal < 50", 'Name DESC').length); // 2
console.log(orders.select('Amount BETWEEN 30 AND 120').length);       // 2

// Standalone evaluation
console.log(DataExpression.evaluate("IIF(qty > 10, 'bulk', 'retail')", { qty: 12 })); // 'bulk'
console.log(DataExpression.evaluate("CONVERT('42', System.Int32) + 1"));               // 43

// Custom functions receive the evaluated arguments: fn(arg1, arg2, ..., context)
DataExpression.registerFunction('DOUBLE', x => x * 2, { minArgs: 1, maxArgs: 1 });
console.log(orders.compute('SUM(Amount)', '') + DataExpression.evaluate('DOUBLE(5)')); // 180
```

`select(filter, sort, DataViewRowState)` also accepts a JavaScript predicate `row => boolean` or a criteria object `{ Name: 'Ann' }`. String comparisons follow `table.caseSensitive` (false by default, as in .NET).

## DataView and DataRowView

```javascript
const { DataTable, DataView, DataViewRowState, ListChangedType } = require('dotnet-datatable');

const t = new DataTable('Products');
t.columns.add('Id', 'int32');
t.columns.add('Name');
t.columns.add('Price', 'decimal');
t.primaryKey = [t.columns.get('Id')];
[[1, 'Pen', 2], [2, 'Book', 15], [3, 'Lamp', 30]].forEach(v => t.rows.add(v));
t.acceptChanges();

const view = new DataView(t, 'Price > 1', 'Price DESC', DataViewRowState.CurrentRows);
console.log(view.count);                 // 3
for (const drv of view) {                // DataRowView items
    console.log(drv.get('Name'));        // Lamp, Book, Pen
}

view.sort = 'Name ASC';
console.log(view.find('Lamp'));          // 1 (index in the view, -1 when missing)
console.log(view.findRows('Pen').length);// 1

view.on('listChanged', e => console.log(e.listChangedType, e.newIndex));

const drv = view.addNew();               // DataRowView of a pending new row
drv.set('Id', 4);
drv.set('Name', 'Desk');
drv.set('Price', 120);
drv.endEdit();                           // the row is added to the table

view.get(0).set('Price', 3);             // edit through the view
view.get(0).delete();

// Row-state filtered views
const deleted = new DataView(t, '', '', DataViewRowState.Deleted);
console.log(deleted.count);              // 1
const original = new DataView(t, '', 'Id', DataViewRowState.ModifiedOriginal);

// DataView.ToTable(distinct, columns)
const names = new DataView(t, '', 'Name').toTable('Names', true, 'Name');
console.log(names.columns.count, names.rows.count);   // 1 3

console.log(ListChangedType.ItemAdded, t.defaultView.count, original.count);
```

`createChildView(relation)` on a `DataRowView` returns a view of the related child rows, which is how master/detail grids are bound. `view.rowFilter` also accepts a predicate or a criteria object. The fluent 2.x helpers (`where`, `orderBy`, `thenBy`, `take`, `skip`, `getRows`, `toObjects`) are still available.

## DataSet and DataRelation

```javascript
const { DataSet } = require('dotnet-datatable');

const ds = new DataSet('Store');                  // default name: 'NewDataSet'
const customers = ds.tables.add('Customers');
customers.columns.add('Id', 'int32');
customers.columns.add('Name');
const orders = ds.tables.add('Orders');
orders.columns.add('Id', 'int32');
orders.columns.add('CustomerId', 'int32');

// Creates a UniqueConstraint on the parent and a ForeignKeyConstraint on the child
const rel = ds.relations.add('CustomerOrders',
    customers.columns.get('Id'), orders.columns.get('CustomerId'));
rel.nested = true;                                 // nested elements in XML

customers.rows.add([1, 'Ann']);
orders.rows.add([100, 1]);
orders.rows.add([101, 1]);

const ann = customers.rows[0];
console.log(ann.getChildRows('CustomerOrders').length);              // 2
console.log(orders.rows[0].getParentRow('CustomerOrders').get('Name')); // 'Ann'
console.log(rel.childKeyConstraint.deleteRule);                      // 'Cascade'

// Collections
console.log(ds.tables.count, ds.tables.contains('Orders'), ds.relations.count); // 2 true 1
for (const table of ds.tables) console.log(table.tableName);
console.log(customers.childRelations.length, orders.parentRelations.length);    // 1 1

// Multi-column relations: ds.relations.add('R', [colA, colB], [colX, colY])
// Relations without constraints:  ds.relations.add('R', parent, child, false)

ds.acceptChanges();
console.log(ds.hasChanges());                       // false
```

## Loading data: Load, LoadOption, LoadDataRow, DataTableReader

```javascript
const { DataTable, LoadOption } = require('dotnet-datatable');

const source = new DataTable('Products');
source.columns.add('Id', 'int32');
source.columns.add('Name');
source.primaryKey = [source.columns.get('Id')];
source.rows.add([1, 'Pen']);
source.rows.add([2, 'Book']);

// IDataReader over one or more tables
const reader = source.createDataReader();
while (reader.read()) {
    console.log(reader.getInt32(0), reader.getString(reader.getOrdinal('Name')));
}
console.log(source.createDataReader().getSchemaTable().rows.count); // 2 (one per column)

// DataTable.Load creates the schema from the reader when the table is empty
const target = new DataTable('Products');
target.load(source.createDataReader());
console.log(target.rows.count, target.rows[0].rowState);   // 2 'UNCHANGED'

// LoadOption decides how incoming rows combine with existing ones (matched by primary key)
target.primaryKey = [target.columns.get('Id')];
target.rows.find(1).set('Name', 'Local edit');
source.rows.find(1).set('Name', 'Server value');

target.load(source.createDataReader(), LoadOption.PreserveChanges);
const pen = target.rows.find(1);
console.log(pen.get('Name'), pen.get('Name', 'original')); // 'Local edit' 'Server value'

// LoadDataRow: find-or-add by primary key
target.loadDataRow([3, 'Lamp'], true);                 // OverwriteChanges → Unchanged
target.loadDataRow([2, 'Notebook'], LoadOption.Upsert);
console.log(target.rows.find(2).rowState);             // 'MODIFIED'
```

| LoadOption | Existing row | New row |
|---|---|---|
| `OverwriteChanges` | Original and Current are overwritten, so the row becomes Unchanged | Unchanged |
| `PreserveChanges` (default) | Only Original is overwritten and local edits are kept | Unchanged |
| `Upsert` | Only Current is overwritten, so the row becomes Modified (or stays Added) | Added |

`load` also accepts any object with the `IDataReader` shape (`read`, `fieldCount`, `getName`, `getValue`), an array of plain objects, or another DataTable. `ds.load(reader, LoadOption.OverwriteChanges, 'Customers', 'Orders')` fills several tables from a multi-result reader.

## Merge, GetChanges, Copy and Clone

```javascript
const { DataTable, MissingSchemaAction } = require('dotnet-datatable');

const local = new DataTable('Items');
local.columns.add('Id', 'int32');
local.columns.add('Name');
local.primaryKey = [local.columns.get('Id')];
local.rows.add([1, 'A']);
local.rows.add([2, 'B']);
local.acceptChanges();

const schemaOnly = local.clone();          // structure only
const full = local.copy();                 // structure + data with states and versions
console.log(schemaOnly.rows.count, full.rows.count); // 0 2

local.rows.find(2).set('Name', 'B-local');
local.rows.add([3, 'C']);

const changes = local.getChanges();         // a DataTable, or null when nothing changed
console.log(changes.rows.count);            // 2

// The "server" sends back fresh data, with an extra column
const server = full.copy();
server.columns.add('Stock', 'int32');
server.rows.find(1).set('Name', 'A-server');
server.rows.find(2).set('Name', 'B-server');
server.acceptChanges();

local.merge(server, true, MissingSchemaAction.Add);   // preserveChanges = true
console.log(local.columns.contains('Stock'));         // true
console.log(local.rows.find(1).get('Name'));          // 'A-server' (it was unchanged locally)
console.log(local.rows.find(2).get('Name'));          // 'B-local' (local edit preserved)
console.log(local.rows.find(2).get('Name', 'original')); // 'B-server'
```

With `preserveChanges = false` (the default), incoming values overwrite both versions. `MissingSchemaAction` can be `Add` (the default), `AddWithKey`, `Ignore` or `Error`. Schema conflicts raise `mergeFailed`. `DataSet.merge` accepts a DataSet, a DataTable or an array of rows, and also brings in the relations. `DataSet.getChanges()` includes the parent rows that changed child rows need.

## XML, XSD and DiffGram

```javascript
const { DataSet, XmlWriteMode, XmlReadMode } = require('dotnet-datatable');

const ds = new DataSet('Store');
const t = ds.tables.add('Products');
t.columns.add('Id', 'int32');
t.columns.add('Name');
t.primaryKey = [t.columns.get('Id')];
t.rows.add([1, 'Pen']);
t.acceptChanges();
t.rows.find(1).set('Name', 'Fountain pen');

const plain = ds.getXml();                                    // XmlWriteMode.IgnoreSchema
const withSchema = ds.writeXml(XmlWriteMode.WriteSchema);     // inline XSD + data
const diffgram = ds.writeXml(XmlWriteMode.DiffGram);          // current + <diffgr:before>
const xsd = ds.getXmlSchema();

const copy = ds.clone();                                      // a DiffGram needs the schema, as in .NET
copy.readXml(diffgram, XmlReadMode.DiffGram);
const row = copy.tables.get('Products').rows[0];
console.log(row.rowState, row.get('Name', 'original'));       // 'MODIFIED' 'Pen'

const inferred = new DataSet();
console.log(inferred.readXml(plain));                         // 'InferSchema'
console.log(inferred.tables.get('Products').rows.count);      // 1

console.log(withSchema.includes('xs:schema'), xsd.includes('msdata:PrimaryKey'));
```

- `writeXml(target, mode)` writes to a file path, a callback `(xml) => {}` or a writable stream, and always returns the XML string as well. `writeXmlSchema` / `readXmlSchema` work with XSD only.
- `XmlReadMode.Auto` detects DiffGrams and inline schemas, and otherwise infers the schema. Inference creates nested relations, with hidden `<Parent>_Id` columns as in .NET.
- `MappingType.Attribute`, `SimpleContent` and `Hidden` column mappings are respected, and so are nested relations, namespaces and `_xHHHH_` name escaping.
- `DataTable` also has `writeXml`, `readXml`, `getXml`, `writeXmlSchema` and `readXmlSchema`.

## LINQ to DataSet

```javascript
const { DataTable, Enumerable } = require('dotnet-datatable');

const sales = DataTable.fromObjects([
    { region: 'EU', product: 'Pen', amount: 10 },
    { region: 'EU', product: 'Book', amount: 25 },
    { region: 'US', product: 'Pen', amount: 7 }
], { tableName: 'Sales' });

const byRegion = sales.asEnumerable()
    .where(r => r.field('amount') > 5)
    .groupBy(r => r.field('region'))
    .select(g => ({ region: g.key, total: g.sum(r => r.field('amount')) }))
    .orderByDescending(x => x.total)
    .toArray();
console.log(byRegion); // [ { region: 'EU', total: 35 }, { region: 'US', total: 7 } ]

// CopyToDataTable / AsDataView
const pens = sales.asEnumerable().where(r => r.field('product') === 'Pen').copyToDataTable();
console.log(pens.rows.count);                                  // 2
const view = sales.asEnumerable().orderBy('amount').asDataView();
console.log(view.get(0).get('amount'));                        // 7

console.log(Enumerable.range(1, 5).where(n => n % 2).sum());   // 9
```

The available operators are: `where`, `select`, `selectMany`, `orderBy` / `thenBy` (and their `Descending` variants), `groupBy`, `join`, `groupJoin`, `distinct`, `distinctBy`, `union`, `intersect`, `except`, `concat`, `zip`, `skip`, `take`, `skipWhile`, `takeWhile`, `chunk`, `first`, `last`, `single` (each with `OrDefault`), `elementAt`, `any`, `all`, `contains`, `count`, `sum`, `average`, `min`, `max`, `minBy`, `maxBy`, `aggregate`, `sequenceEqual`, `toArray`, `toDictionary`, `toLookup` and `toSet`. Execution is deferred, as in .NET. A string selector is read as a column name.

## Database results

The package does not connect to databases or run SQL. It turns results that you already got from any client into DataTables. Column types are inferred from field metadata when it is available.

```javascript
const { DataTable, DataSet } = require('dotnet-datatable');

// Plain object arrays (Prisma, Knex, Drizzle, Sequelize raw, SQLite...)
const users = DataTable.fromObjects([{ id: 1, name: 'Ann' }], { tableName: 'Users', primaryKey: 'id' });

// Provider result objects: pg { rows, fields }, mysql2 [rows, fields], mssql { recordset(s) },
// libSQL { rows, columns }, OracleDB { rows, metaData }, { data: [...] } wrappers, custom rowsPath/fieldsPath
const oracle = DataTable.fromQueryResult({
    rows: [[1, 'Mario']],
    metaData: [{ name: 'ID', dbTypeName: 'NUMBER' }, { name: 'FULL_NAME', dbTypeName: 'VARCHAR2' }]
}, { tableName: 'Users', primaryKey: 'id', columnNameTransform: 'camelCase' });
console.log(oracle.find(1).get('fullName')); // 'Mario'

// Several recordsets (e.g. mssql) into a DataSet with relations
const ds = DataSet.fromRecordsets([
    [{ id: 1, name: 'Ann' }],
    [{ id: 10, userId: 1 }]
], {
    tableNames: ['Users', 'Orders'],
    relations: [{ name: 'UserOrders', parentTable: 'Users', parentColumn: 'id', childTable: 'Orders', childColumn: 'userId' }]
});
console.log(ds.tables.get('Users').rows[0].getChildRows('UserOrders').length, users.rows.count); // 1 1
```

Metadata mapping is best effort. Here is how the main database types map:

| Database | Database types → column type |
|---|---|
| PostgreSQL | `int2/int4` → integer, `int8` → bigint, `numeric/float` → number, `bool` → boolean, `timestamp/date` → date, `json/jsonb` → json, `bytea` → buffer |
| MySQL | `INT` → integer, `BIGINT` → bigint, `TINYINT(1)` → boolean, `DATETIME` → date, `JSON` → json, `BLOB` → buffer |
| SQL Server | `int` → integer, `bigint` → bigint, `bit` → boolean, `datetime2` → date, `varbinary` → buffer |
| SQLite | `INTEGER`, `REAL`, `TEXT`, `BLOB` |
| OracleDB | `NUMBER` → number, `VARCHAR2` → string, `DATE` → date, `BLOB` → buffer |

Loader options:
- `columns`, `includeColumns`, `excludeColumns`, `renameColumns`
- `columnNameTransform`, `convertTypes`, `strict`
- `rowState`, `clearBeforeLoad`

## Change sets and sync

`getChangeSet()` returns a plain, serializable snapshot of the pending changes, and `getCommands()` returns insert/update/delete descriptors keyed by primary key. You can send either to an API and apply it elsewhere:

```javascript
const { DataTable } = require('dotnet-datatable');

const source = DataTable.fromObjects([{ id: 1, name: 'Alice' }, { id: 2, name: 'Bob' }],
    { tableName: 'Users', primaryKey: 'id' });
source.acceptChanges();
source.find(1).set('name', 'Alice Updated');
source.find(2).delete();
source.addRow({ id: 3, name: 'Cara' });

const changeSet = source.getChangeSet();
console.log(changeSet.modified[0].changedColumns);       // ['name']

const target = DataTable.fromObjects([{ id: 1, name: 'Alice' }, { id: 2, name: 'Bob' }],
    { tableName: 'Users', primaryKey: 'id' });
target.applyChangeSet(changeSet, { missingRowAction: 'error', conflictPolicy: 'overwrite', strict: true });
console.log(target.toObjects());   // [ { id: 1, name: 'Alice Updated' }, { id: 3, name: 'Cara' } ]

const { inserts, updates, deletes } = source.getCommands();
console.log(inserts.length, updates.length, deletes.length); // 1 1 1
```

The `DataTableChangeSet` and `DataSetChangeSet` classes are also available from `dotnet-datatable/change-tracking`.

## JSON serialization

```javascript
const { DataSet, DataTable } = require('dotnet-datatable');

const t = DataTable.fromObjects([{ id: 1, at: new Date('2024-01-01'), big: 10n }], { tableName: 'T', primaryKey: 'id' });
t.acceptChanges();
t.rows[0].set('big', 11n);

const json = t.serialize();                  // schema + rows + states + original values
const back = DataTable.deserialize(json);
console.log(back.rows[0].rowState, back.rows[0].get('big', 'original'), back.rows[0].get('at') instanceof Date);
// 'MODIFIED' 10n true

const ds = new DataSet('S');
ds.tables.add(back);
const restored = DataSet.deserialize(ds.serialize());   // relations and foreign keys included
console.log(restored.tables.get('T').rows.count);       // 1
console.log(JSON.stringify(t.toObjects({ dateMode: 'iso-string', bigIntMode: 'string' })));
```

`toJSON()` and `toObjects()` produce plain data. `serialize` / `deserialize` round-trip everything, including dates, bigints, buffers, row states and versions.

## Debugging

```javascript
const { DataTable } = require('dotnet-datatable');
const t = DataTable.fromObjects([{ id: 1, name: 'Ann' }], { tableName: 'People', primaryKey: 'id' });

console.log(t.toDebugString());         // aligned text grid with row states
console.table(t.toConsoleTable());
console.log(t.toDebugView().rowCount);  // structured snapshot (also on DataRow, DataView, DataSet)
console.log(t.getSchema().primaryKey);  // ['id']
```

## TypeScript

Declarations ship with the package. Rows can be typed:

```typescript
import { DataTable, DataRowVersion, LoadOption, ConstraintException } from 'dotnet-datatable';

interface Customer { id: number; name: string; email: string; }

const customers = DataTable.fromObjects<Customer>([{ id: 1, name: 'Ann', email: 'a@x.it' }], {
  tableName: 'Customers', primaryKey: 'id'
});

const row = customers.rows.find(1);
const name: string | undefined = row?.get('name');            // typed by column
const original = row?.get('email', DataRowVersion.Original);
const total = customers.asEnumerable().count(r => r.name.startsWith('A')); // typed accessors
```

## Errors

Each exception is exported under its 2.x name and under its .NET name:

| .NET | Library class |
|---|---|
| `DataException` | `DataTableError` (base class) |
| `ConstraintException` | `ConstraintViolationError` (`DuplicatePrimaryKeyError` is a subclass) |
| `NoNullAllowedException` | `NoNullAllowedError` |
| `ReadOnlyException` | `ReadOnlyColumnError` |
| `InvalidConstraintException` | `InvalidConstraintError` |
| `RowNotInTableException` | `RowNotInTableError` |
| `DeletedRowInaccessibleException` | `DeletedRowInaccessibleError` |
| `VersionNotFoundException` | `VersionNotFoundError` |
| `MissingPrimaryKeyException` | `MissingPrimaryKeyError` |
| `DuplicateNameException` | `DuplicateNameError` |
| `InvalidExpressionException` | `InvalidExpressionError` |
| `SyntaxErrorException` | `ExpressionSyntaxError` |
| `EvaluateException` | `EvaluateError` |

These classes are thrown as well: `ColumnNotFoundError`, `TypeMismatchError`, `SchemaMismatchError`, `InvalidRowStateError`.

## Extensions beyond System.Data

The 2.x convenience API is kept, so these keep working:
- **Building tables:** `DataTable.fromObjects / fromQueryResult`, `addColumn`, `addRow`.
- **Finding rows:** `find`, `findRows`, `findOne`.
- **Reshaping data:** `join`, `groupBy`, `distinct`, `union`, `sort*`.
- **Merging rows:** `mergeRows` and `loadRows`.
- **Schemas:** `exportSchema` / `importSchema` / `compareSchema` / `updateSchema`.
- **Check constraints:** `CheckConstraint` / `addCheckConstraint` (SQL CHECK constraints).
- **DataSet helpers:** `addTable`, `table(name)`, `addRelation(name, parentTable, childTable, parentCol, childCol)`, `getRelation`.
- **Change tracking:** `getChangeSet` / `applyChangeSet` / `getCommands`.
- **Debugging:** the debug helpers above.

## Migrating from 2.x

| 2.x | 3.0 |
|---|---|
| `table.clone()` copied the data | `clone()` copies the **schema only** (as in .NET). Use `copy()` for schema + data. |
| `table.getChanges()` returned an array of rows | Returns a `DataTable` (or `null`). Use `getChangedRows()` for the old array. |
| `ds.tables` was a `Map` | It is a `DataTableCollection`. `get`, `has`, `keys`, `values`, `entries`, `forEach` and `size` still work, and it is now indexable (`ds.tables[0]`) with `count`, `contains` and `add(name)`. |
| `ds.relations` was an array | It is a `DataRelationCollection`. Array helpers (`find`, `filter`, `map`, `length`, iteration) still work. |
| Relations were navigation only | Relations create a `UniqueConstraint` and a `ForeignKeyConstraint` by default. Pass `createConstraints = false` for the old behavior. |
| `view.sort(...)` was a method | `sort` is a string property (`view.sort = 'Name DESC'`). Use `setSort()` / `orderBy()` for the fluent style. |
| Iterating a DataView yielded `DataRow` objects | It yields `DataRowView` objects. Use `view.getRows()` for DataRows. `drv.get(...)` / `drv.row` still work. |
| `merge` overwrote current values | With `preserveChanges = true`, incoming values go to the Original version and local edits are kept. The default `missingSchemaAction` is `'add'`. |
| `select()` returned rows or a view in some overloads | It always returns `DataRow[]`. |
| You could read the values of a deleted row | Reading a deleted row's current version throws `DeletedRowInaccessibleException`. Read it with `row.get(col, 'original')`. |
| `delete()` on an Added row marked it Deleted | The row is detached, as in .NET. |
| `rows.remove(row)` | Now behaves like .NET: delete followed by accept (no Deleted state is left behind). |
| `new DataSet()` was named `''` | The default name is `'NewDataSet'`. |
| `view.toTable()` produced Unchanged rows | Its rows are `Added`, as in .NET. |

## Differences from .NET

- JavaScript has no indexers, so `row["Name"]` becomes `row.get('Name')` or `row.Name`, and `Rows[0]` becomes `rows[0]`. `DBNull.Value` is `null`.
- Events use `on(name, handler)` and receive a single event-args object.
- `decimal` is stored as a JavaScript `number`. Use `bigint` for 64-bit integers.
- There is no `DataAdapter` or `DbCommand`, so no database I/O. Use `load()` with your own reader, or `fromQueryResult()`, and send `getCommands()` / `getChangeSet()` to your data layer.
- Binary remoting serialization is not available (`remotingFormat` is informational). Use `serialize()` or XML.
- Typed DataSets (XSD code generation) are out of scope. Use TypeScript generics instead.

## License

MIT

## Disclaimer

This project is an independent JavaScript implementation of the System.Data programming model. It is not affiliated with or endorsed by Microsoft or the .NET Foundation.
