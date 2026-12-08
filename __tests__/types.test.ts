import {
  AcceptRejectRule,
  ConstraintException,
  DataColumn,
  DataExpression,
  DataRelation,
  DataRowState,
  DataRowVersion,
  DataSet,
  DataTable,
  DataTableReader,
  DataView,
  DataViewRowState,
  Enumerable,
  ForeignKeyConstraint,
  LoadOption,
  Rule,
  UniqueConstraint,
  XmlReadMode,
  XmlWriteMode,
  type DataRowStateValue,
  type DataTableDebugView,
  type DataTableSchemaDebugView
} from 'dotnet-datatable';
import { DataTableChangeSet } from 'dotnet-datatable/change-tracking';

interface Customer {
  id: number;
  name: string;
  email: string;
}

// ---- 2.x API keeps compiling
const customers = DataTable.fromObjects<Customer>([
  { id: 1, name: 'Mario', email: 'mario@test.it' },
  { id: 2, name: 'Laura', email: 'laura@test.it' }
], {
  tableName: 'Customers',
  primaryKey: 'id'
});

const first = customers.find(1);
const email: string | undefined = first?.get('email');
const rows: Customer[] = customers.toObjects();
const schema: DataTableSchemaDebugView = customers.getSchema();
const debugView: DataTableDebugView = customers.toDebugView();

const dataSet = new DataSet('CRM');
dataSet.addTable(customers);
dataSet.merge(customers, { missingSchemaAction: 'ignore' });

const changeSet = DataTableChangeSet.fromTable(customers);

// ---- System.Data style API
const orders = new DataTable('Orders');
const idColumn = orders.columns.add('Id', 'int32');
idColumn.autoIncrement = true;
orders.columns.add('CustomerId', 'int32');
orders.columns.add('Amount', 'decimal');
orders.columns.add(new DataColumn('Total', 'decimal', 'Amount * 1.22'));
orders.primaryKey = [idColumn];

const row = orders.newRow();
row.set('CustomerId', 1);
row.set('Amount', 10);
orders.rows.add(row);
const state: DataRowStateValue = row.rowState;
const amount = row.field<number>('Amount', DataRowVersion.Current);

dataSet.tables.add(orders);
const relation: DataRelation = dataSet.relations.add(
  'CustomerOrders',
  customers.columns.get('id'),
  orders.columns.get('CustomerId')
);
const fk = relation.childKeyConstraint as ForeignKeyConstraint;
fk.deleteRule = Rule.Cascade;
fk.acceptRejectRule = AcceptRejectRule.None;
const pk = relation.parentKeyConstraint as UniqueConstraint;

const selected = orders.select('Amount > 5', 'Amount DESC', DataViewRowState.CurrentRows);
const total: unknown = orders.compute('SUM(Amount)', null);
const changes: DataTable | null = orders.getChanges();

const view = new DataView(orders, 'Amount > 0', 'Amount DESC', DataViewRowState.CurrentRows);
view.on('listChanged', args => void args.listChangedType);
for (const rowView of view) {
  void rowView.get('Amount');
}
const projected = view.toTable(true, 'CustomerId');

const reader: DataTableReader = orders.createDataReader();
while (reader.read()) {
  void reader.getValue(0);
}
const loaded = new DataTable('Copy');
loaded.load(orders.createDataReader(), LoadOption.OverwriteChanges);

const totalsByCustomer = orders.asEnumerable()
  .where(r => (r.field<number>('Amount') ?? 0) > 0)
  .groupBy(r => r.field<number>('CustomerId'))
  .select(g => ({ customerId: g.key, total: g.sum(r => r.field<number>('Amount')) }))
  .toArray();

const expressionValue = DataExpression.evaluate('IIF(a > b, a, b)', { a: 1, b: 2 });

const xml = dataSet.writeXml(XmlWriteMode.DiffGram);
const restored = new DataSet();
restored.readXml(xml, XmlReadMode.DiffGram);

try {
  dataSet.enforceConstraints = true;
} catch (error) {
  if (error instanceof ConstraintException) {
    void error.innerError;
  }
}

const unchanged: boolean = DataRowState.isUnchanged(row.rowState);

void [email, rows, schema, debugView, changeSet, state, amount, pk, selected, total, changes,
  projected, totalsByCustomer, expressionValue, unchanged];

// ---- README TypeScript snippet
const typedRow = customers.rows.find(1);
const typedName: string | undefined = typedRow?.get('name');
const typedOriginal = typedRow?.get('email', DataRowVersion.Original);
const startsWithA: number = customers.asEnumerable().count(r => r.name.startsWith('A'));
void [typedName, typedOriginal, startsWithA];
