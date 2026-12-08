'use strict';

const fs = require('fs');
const DataTypes = require('../core/DataTypes');
const DataRowState = require('../enums/DataRowState');
const { DataRowAction, MappingType, Rule, AcceptRejectRule, XmlWriteMode, XmlReadMode } = require('../enums');
const {
    XmlParseError,
    attr,
    childrenByLocalName,
    decodeName,
    descendants,
    firstChild,
    localName,
    parse
} = require('./XmlParser');
const { SchemaMismatchError } = require('../errors');

/**
 * XML support for DataTable / DataSet: WriteXml (IgnoreSchema, WriteSchema, DiffGram),
 * WriteXmlSchema (XSD with msdata annotations, compatible with .NET), ReadXml (Auto,
 * ReadSchema, IgnoreSchema, InferSchema, DiffGram) and ReadXmlSchema.
 */

const NS_XS = 'http://www.w3.org/2001/XMLSchema';
const NS_MSDATA = 'urn:schemas-microsoft-com:xml-msdata';
const NS_DIFFGR = 'urn:schemas-microsoft-com:xml-diffgram-v1';
const NS_DTJS = 'urn:dotnet-datatable';
const DECLARATION = '<?xml version="1.0" standalone="yes"?>';

// =====================================================================
// helpers
// =====================================================================

function escapeText(value) {
    return String(value).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function escapeAttr(value) {
    return escapeText(value).replace(/"/g, '&quot;').replace(/\r/g, '&#xD;').replace(/\n/g, '&#xA;').replace(/\t/g, '&#x9;');
}

/** XmlConvert.EncodeLocalName: "Order Date" -> "Order_x0020_Date". */
function encodeName(name) {
    const text = String(name);
    if (text === '') return '_x0000_';
    let output = '';
    for (let i = 0; i < text.length; i++) {
        const ch = text[i];
        const valid = i === 0 ? /[A-Za-z_À-￯]/.test(ch) : /[A-Za-z0-9_.\-·À-￯]/.test(ch);
        if (!valid || (ch === '_' && /^_x[0-9A-Fa-f]{4}_/.test(text.slice(i)))) {
            output += `_x${ch.charCodeAt(0).toString(16).toUpperCase().padStart(4, '0')}_`;
        } else {
            output += ch;
        }
    }
    return output;
}

function attrs(map) {
    return Object.entries(map)
        .filter(([, value]) => value !== undefined && value !== null && value !== false)
        .map(([key, value]) => ` ${key}="${escapeAttr(value === true ? 'true' : value)}"`)
        .join('');
}

function loadSource(source) {
    if (source === null || source === undefined) {
        throw new XmlParseError('readXml() requires an XML string, a Buffer or a file path.');
    }
    if (Buffer.isBuffer(source)) return source.toString('utf8');
    const text = String(source);
    if (text.trimStart().startsWith('<')) return text;
    if (text.length < 4096 && fs.existsSync(text)) return fs.readFileSync(text, 'utf8');
    return text;
}

const WRITE_MODES = new Set(['ignoreschema', 'writeschema', 'diffgram']);

function isModeLike(value) {
    return typeof value === 'string' && WRITE_MODES.has(value.toLowerCase());
}

function isOptionsObject(value) {
    return value !== null && typeof value === 'object' && typeof value.write !== 'function' && !Buffer.isBuffer(value);
}

function normalizeWriteOptions(target, modeOrOptions) {
    let options = {};
    if (isModeLike(target)) options.mode = target;
    else if (isOptionsObject(target)) options = { ...target };
    if (typeof modeOrOptions === 'string') options.mode = modeOrOptions;
    else if (modeOrOptions && typeof modeOrOptions === 'object') options = { ...options, ...modeOrOptions };
    options.mode = XmlWriteMode.normalize(options.mode, XmlWriteMode.IgnoreSchema);
    return options;
}

/** Sends the XML to a file path, a callback or a writable stream; always returns it. */
function output(xml, target) {
    if (target === undefined || target === null || isModeLike(target) || isOptionsObject(target)) {
        return xml;
    }
    if (typeof target === 'string') {
        fs.writeFileSync(target, xml, 'utf8');
    } else if (typeof target === 'function') {
        target(xml);
    } else if (typeof target.write === 'function') {
        target.write(xml);
    }
    return xml;
}

function columnValueText(column, value) {
    return DataTypes.toXmlString(value, column.dataType);
}

// =====================================================================
// writing data
// =====================================================================

function tableContext(table, options = {}) {
    const ds = table.dataSet;
    const tables = [table];
    if (options.writeHierarchy && ds) {
        for (let i = 0; i < tables.length; i++) {
            for (const relation of tables[i].childRelations) {
                if (!tables.includes(relation.childTable)) tables.push(relation.childTable);
            }
        }
    }
    return {
        rootName: ds ? (ds.dataSetName || 'NewDataSet') : 'DocumentElement',
        namespace: ds ? ds.namespace : table.namespace,
        tables,
        relations: ds ? ds.relations.toArray().filter(r => tables.includes(r.parentTable) && tables.includes(r.childTable)) : [],
        dataSet: ds,
        mainTable: table,
        caseSensitive: table.caseSensitive,
        locale: table.locale
    };
}

function dataSetContext(dataSet) {
    return {
        rootName: dataSet.dataSetName || 'NewDataSet',
        namespace: dataSet.namespace,
        tables: dataSet.tables.toArray(),
        relations: dataSet.relations.toArray(),
        dataSet,
        mainTable: null,
        caseSensitive: dataSet.caseSensitive,
        locale: dataSet.locale
    };
}

function nestedParentRelation(ctx, table) {
    return ctx.relations.find(relation => relation.nested && relation.childTable === table && relation.parentTable !== table) || null;
}

function writeData(ctx, options) {
    const mode = options.mode;
    const lines = [];
    if (options.declaration !== false) lines.push(DECLARATION);

    if (mode === XmlWriteMode.DiffGram) {
        writeDiffGram(ctx, lines);
        return lines.join('\n');
    }

    const rootName = encodeName(ctx.rootName);
    lines.push(`<${rootName}${ctx.namespace ? attrs({ xmlns: ctx.namespace }) : ''}>`);
    if (mode === XmlWriteMode.WriteSchema) {
        for (const line of writeSchema(ctx).split('\n')) lines.push(`  ${line}`);
    }
    for (const table of ctx.tables) {
        if (nestedParentRelation(ctx, table)) continue;
        for (const row of table.rows._rows) {
            if (row._current === null) continue;
            writeRowElement(ctx, row, 'current', lines, '  ', true, null);
        }
    }
    lines.push(`</${rootName}>`);
    return lines.join('\n');
}

function writeRowElement(ctx, row, version, lines, indent, nest, extraAttributes) {
    const table = row._table;
    const tag = encodeName(table.tableName);
    const attributes = { ...(extraAttributes || {}) };
    const elements = [];
    let simpleContent = null;
    for (const column of table.columns) {
        const mapping = column.columnMapping;
        if (mapping === MappingType.Hidden && !options_includeHidden(ctx)) continue;
        const value = row._readValue(column, version);
        if (value === null || value === undefined) continue;
        const text = columnValueText(column, value);
        if (mapping === MappingType.Attribute || mapping === MappingType.Hidden) {
            attributes[encodeName(column.columnName)] = text;
        } else if (mapping === MappingType.SimpleContent) {
            simpleContent = text;
        } else {
            elements.push(`${indent}  <${encodeName(column.columnName)}>${escapeText(text)}</${encodeName(column.columnName)}>`);
        }
    }
    const children = [];
    if (nest) {
        for (const relation of ctx.relations) {
            if (!relation.nested || relation.parentTable !== table || !ctx.tables.includes(relation.childTable)) continue;
            for (const child of relation.getChildRows(row)) {
                writeRowElement(ctx, child, 'current', children, `${indent}  `, true, null);
            }
        }
    }
    if (simpleContent !== null && elements.length === 0 && children.length === 0) {
        lines.push(`${indent}<${tag}${attrs(attributes)}>${escapeText(simpleContent)}</${tag}>`);
    } else if (elements.length === 0 && children.length === 0) {
        lines.push(`${indent}<${tag}${attrs(attributes)} />`);
    } else {
        lines.push(`${indent}<${tag}${attrs(attributes)}>`);
        lines.push(...elements, ...children);
        lines.push(`${indent}</${tag}>`);
    }
}

function options_includeHidden(ctx) {
    return ctx._includeHidden === true;
}

function writeDiffGram(ctx, lines) {
    const rootName = encodeName(ctx.rootName);
    ctx._includeHidden = true;
    lines.push(`<diffgr:diffgram${attrs({ 'xmlns:msdata': NS_MSDATA, 'xmlns:diffgr': NS_DIFFGR })}>`);
    lines.push(`  <${rootName}${ctx.namespace ? attrs({ xmlns: ctx.namespace }) : ''}>`);
    const before = [];
    const errors = [];
    for (const table of ctx.tables) {
        let order = 0;
        for (const row of table.rows._rows) {
            const id = `${table.tableName}${row._rowId}`;
            const rowOrder = String(order++);
            const state = row.rowState;
            if (row._current !== null) {
                writeRowElement(ctx, row, 'current', lines, '    ', false, {
                    'diffgr:id': id,
                    'msdata:rowOrder': rowOrder,
                    'diffgr:hasChanges': state === DataRowState.ADDED ? 'inserted' : (state === DataRowState.MODIFIED ? 'modified' : undefined),
                    'diffgr:hasErrors': row.hasErrors ? 'true' : undefined
                });
            }
            if (state === DataRowState.MODIFIED || state === DataRowState.DELETED) {
                writeRowElement(ctx, row, 'original', before, '    ', false, { 'diffgr:id': id, 'msdata:rowOrder': rowOrder });
            }
            if (row.hasErrors) {
                const columnErrors = row.getColumnsInError()
                    .map(column => `      <${encodeName(column.columnName)}${attrs({ 'diffgr:Error': row.getColumnError(column) })} />`);
                const errorAttrs = attrs({ 'diffgr:id': id, 'diffgr:Error': row.rowError || undefined });
                if (columnErrors.length === 0) {
                    errors.push(`    <${encodeName(table.tableName)}${errorAttrs} />`);
                } else {
                    errors.push(`    <${encodeName(table.tableName)}${errorAttrs}>`, ...columnErrors, `    </${encodeName(table.tableName)}>`);
                }
            }
        }
    }
    lines.push(`  </${rootName}>`);
    if (before.length > 0) {
        lines.push('  <diffgr:before>', ...before, '  </diffgr:before>');
    }
    if (errors.length > 0) {
        lines.push('  <diffgr:errors>', ...errors, '  </diffgr:errors>');
    }
    lines.push('</diffgr:diffgram>');
}

// =====================================================================
// writing schema (XSD)
// =====================================================================

function xsdTypeOf(column) {
    const descriptor = DataTypes.getType(column.dataType);
    return descriptor.xsd || 'xs:string';
}

function writeSchema(ctx) {
    const root = encodeName(ctx.rootName);
    const lines = [];
    const nsAttrs = {
        id: root,
        targetNamespace: ctx.namespace || undefined,
        xmlns: ctx.namespace || '',
        'xmlns:mstns': ctx.namespace || undefined,
        'xmlns:xs': NS_XS,
        'xmlns:msdata': NS_MSDATA,
        'xmlns:dtjs': NS_DTJS,
        attributeFormDefault: ctx.namespace ? 'qualified' : undefined,
        elementFormDefault: ctx.namespace ? 'qualified' : undefined
    };
    lines.push(`<xs:schema${attrs(nsAttrs)}>`);
    const rootAttrs = {
        name: root,
        'msdata:IsDataSet': 'true',
        'msdata:MainDataTable': ctx.mainTable ? ctx.mainTable.tableName : undefined,
        'msdata:CaseSensitive': ctx.caseSensitive ? 'true' : undefined,
        'msdata:Locale': ctx.locale || undefined,
        'msdata:UseCurrentLocale': ctx.locale ? undefined : 'true'
    };
    lines.push(`  <xs:element${attrs(rootAttrs)}>`);
    lines.push('    <xs:complexType>');
    lines.push('      <xs:choice minOccurs="0" maxOccurs="unbounded">');
    for (const table of ctx.tables) {
        if (nestedParentRelation(ctx, table)) continue;
        writeTableSchemaElement(ctx, table, lines, '        ', new Set());
    }
    lines.push('      </xs:choice>');
    lines.push('    </xs:complexType>');

    const prefix = ctx.namespace ? 'mstns:' : '';
    for (const table of ctx.tables) {
        for (const constraint of table.constraints._uniques()) {
            lines.push(`    <xs:unique${attrs({
                name: constraint.constraintName,
                'msdata:TableNamespace': table._namespace || undefined,
                'msdata:PrimaryKey': constraint.isPrimaryKey ? 'true' : undefined
            })}>`);
            lines.push(`      <xs:selector xpath=".//${prefix}${escapeAttr(encodeName(table.tableName))}" />`);
            for (const column of constraint.columns) {
                const isAttribute = column.columnMapping === MappingType.Attribute;
                lines.push(`      <xs:field xpath="${isAttribute ? '@' : prefix}${escapeAttr(encodeName(column.columnName))}" />`);
            }
            lines.push('    </xs:unique>');
        }
    }
    for (const table of ctx.tables) {
        for (const fk of table.constraints._foreignKeys()) {
            if (!ctx.tables.includes(fk.relatedTable)) continue;
            const unique = fk.relatedTable.constraints._findUnique(fk.relatedColumns);
            if (!unique) continue;
            const relation = fk._relation;
            lines.push(`    <xs:keyref${attrs({
                name: relation ? relation.relationName : fk.constraintName,
                refer: unique.constraintName,
                'msdata:ConstraintName': relation && relation.relationName !== fk.constraintName ? fk.constraintName : undefined,
                'msdata:ConstraintOnly': relation ? undefined : 'true',
                'msdata:IsNested': relation && relation.nested ? 'true' : undefined,
                'msdata:DeleteRule': fk.deleteRule !== Rule.Cascade ? fk.deleteRule : undefined,
                'msdata:UpdateRule': fk.updateRule !== Rule.Cascade ? fk.updateRule : undefined,
                'msdata:AcceptRejectRule': fk.acceptRejectRule !== AcceptRejectRule.None ? fk.acceptRejectRule : undefined
            })}>`);
            lines.push(`      <xs:selector xpath=".//${prefix}${escapeAttr(encodeName(table.tableName))}" />`);
            for (const column of fk.columns) {
                const isAttribute = column.columnMapping === MappingType.Attribute;
                lines.push(`      <xs:field xpath="${isAttribute ? '@' : prefix}${escapeAttr(encodeName(column.columnName))}" />`);
            }
            lines.push('    </xs:keyref>');
        }
    }
    lines.push('  </xs:element>');

    const loose = ctx.relations.filter(relation => !relation._childKeyConstraint);
    if (loose.length > 0) {
        lines.push('  <xs:annotation>');
        lines.push('    <xs:appinfo>');
        for (const relation of loose) {
            lines.push(`      <msdata:Relationship${attrs({
                name: relation.relationName,
                'msdata:parent': relation.parentTable.tableName,
                'msdata:child': relation.childTable.tableName,
                'msdata:parentkey': relation.parentColumns.map(c => c.columnName).join(' '),
                'msdata:childkey': relation.childColumns.map(c => c.columnName).join(' '),
                'msdata:IsNested': relation.nested ? 'true' : undefined
            })} />`);
        }
        lines.push('    </xs:appinfo>');
        lines.push('  </xs:annotation>');
    }
    lines.push('</xs:schema>');
    return lines.join('\n');
}

function columnSchemaAttributes(column) {
    const descriptor = DataTypes.getType(column.dataType);
    const defaultValue = typeof column.defaultValue === 'function' ? null : column.defaultValue;
    return {
        name: encodeName(column.columnName),
        'msdata:ReadOnly': column.readOnly && !column.isComputed ? 'true' : undefined,
        'msdata:AutoIncrement': column.autoIncrement ? 'true' : undefined,
        'msdata:AutoIncrementSeed': column.autoIncrement && column.autoIncrementSeed !== 0 ? String(column.autoIncrementSeed) : undefined,
        'msdata:AutoIncrementStep': column.autoIncrement && column.autoIncrementStep !== 1 ? String(column.autoIncrementStep) : undefined,
        'msdata:Caption': column._caption ? column._caption : undefined,
        'msdata:Expression': typeof column.expression === 'string' && column.expression ? column.expression : undefined,
        'msdata:DataType': descriptor.xsd === 'xs:anyType' || ['guid', 'char', 'timespan'].includes(descriptor.name) ? descriptor.netName : undefined,
        'msdata:DateTimeMode': descriptor.name === 'date' && column.dateTimeMode !== 'UnspecifiedLocal' ? column.dateTimeMode : undefined,
        'dtjs:DataType': descriptor.name,
        type: column.maxLength > 0 ? undefined : xsdTypeOf(column),
        default: defaultValue !== null && defaultValue !== undefined ? columnValueText(column, defaultValue) : undefined
    };
}

function writeTableSchemaElement(ctx, table, lines, indent, visiting) {
    visiting.add(table);
    const nestedRelation = nestedParentRelation(ctx, table);
    lines.push(`${indent}<xs:element${attrs({
        name: encodeName(table.tableName),
        'msdata:CaseSensitive': table._caseSensitive !== null && table._caseSensitive !== ctx.caseSensitive ? String(table._caseSensitive) : undefined,
        'msdata:Locale': table._locale || undefined,
        minOccurs: nestedRelation ? '0' : undefined,
        maxOccurs: nestedRelation ? 'unbounded' : undefined
    })}>`);
    lines.push(`${indent}  <xs:complexType>`);
    const columns = table.columns.toArray();
    const simple = columns.find(column => column.columnMapping === MappingType.SimpleContent);
    const attributeColumns = columns.filter(column => column.columnMapping === MappingType.Attribute || column.columnMapping === MappingType.Hidden);
    const writeAttribute = (column, pad) => {
        const base = columnSchemaAttributes(column);
        lines.push(`${pad}<xs:attribute${attrs({
            ...base,
            'msdata:ColumnMapping': column.columnMapping === MappingType.Hidden ? 'Hidden' : undefined,
            use: column.allowNull ? undefined : 'required'
        })} />`);
    };
    if (simple) {
        lines.push(`${indent}    <xs:simpleContent${attrs({ 'msdata:ColumnName': simple.columnName, 'msdata:Ordinal': String(simple.ordinal) })}>`);
        lines.push(`${indent}      <xs:extension base="${xsdTypeOf(simple)}">`);
        for (const column of attributeColumns) writeAttribute(column, `${indent}        `);
        lines.push(`${indent}      </xs:extension>`);
        lines.push(`${indent}    </xs:simpleContent>`);
    } else {
        const elementColumns = columns.filter(column => column.columnMapping === MappingType.Element);
        const nestedChildren = ctx.relations.filter(relation => relation.nested && relation.parentTable === table
            && relation.childTable !== table && ctx.tables.includes(relation.childTable) && !visiting.has(relation.childTable));
        if (elementColumns.length > 0 || nestedChildren.length > 0) {
            lines.push(`${indent}    <xs:sequence>`);
            for (const column of elementColumns) {
                const base = columnSchemaAttributes(column);
                const extra = { ...base, minOccurs: column.allowNull ? '0' : undefined };
                if (column.maxLength > 0) {
                    lines.push(`${indent}      <xs:element${attrs(extra)}>`);
                    lines.push(`${indent}        <xs:simpleType>`);
                    lines.push(`${indent}          <xs:restriction base="xs:string">`);
                    lines.push(`${indent}            <xs:maxLength value="${column.maxLength}" />`);
                    lines.push(`${indent}          </xs:restriction>`);
                    lines.push(`${indent}        </xs:simpleType>`);
                    lines.push(`${indent}      </xs:element>`);
                } else {
                    lines.push(`${indent}      <xs:element${attrs(extra)} />`);
                }
            }
            for (const relation of nestedChildren) {
                writeTableSchemaElement(ctx, relation.childTable, lines, `${indent}      `, visiting);
            }
            lines.push(`${indent}    </xs:sequence>`);
        }
        for (const column of attributeColumns) writeAttribute(column, `${indent}    `);
    }
    lines.push(`${indent}  </xs:complexType>`);
    lines.push(`${indent}</xs:element>`);
    visiting.delete(table);
}

// =====================================================================
// reading schema
// =====================================================================

/**
 * Target abstraction so the same reader works for a DataSet or a standalone DataTable.
 */
function dataSetTarget(dataSet) {
    return {
        dataSet,
        getTable(name, create) {
            let table = dataSet.tables.get(name);
            if (!table && create) table = dataSet.tables.add(name);
            return table || null;
        },
        tables: () => dataSet.tables.toArray(),
        canRelate: true
    };
}

function tableTarget(table, mainTableName = null) {
    return {
        dataSet: null,
        table,
        getTable(name, create) {
            const wanted = mainTableName || table.tableName;
            if (!table.tableName && create && (!mainTableName || name === mainTableName)) {
                table._tableName = name;
                return table;
            }
            if (name === table.tableName || (wanted && name === wanted)) return table;
            return null;
        },
        tables: () => [table],
        canRelate: false
    };
}

function findSchemaElement(doc) {
    if (localName(doc.name) === 'schema') return doc;
    const direct = doc.children.find(child => localName(child.name) === 'schema');
    if (direct) return direct;
    return descendants(doc, 'schema')[0] || null;
}

function mapXsdType(element) {
    const own = attr(element, 'DataType');
    const dtjs = element.attributes['dtjs:DataType'];
    if (dtjs) return dtjs;
    if (own) {
        try {
            const normalized = DataTypes.normalizeType(own.split(',')[0].trim());
            if (normalized) return normalized;
        } catch (_) { /* fall through */ }
    }
    let xsd = element.attributes.type;
    if (!xsd) {
        const restriction = descendants(element, 'restriction')[0];
        if (restriction) xsd = restriction.attributes.base;
    }
    return xsd ? DataTypes.fromXsdType(localName(xsd)) || 'string' : 'string';
}

function maxLengthOf(element) {
    const node = descendants(element, 'maxLength')[0];
    return node ? Number(node.attributes.value) : undefined;
}

function readSchemaInto(target, schemaElement, options = {}) {
    const rootElements = childrenByLocalName(schemaElement, 'element');
    let datasetElement = rootElements.find(el => attr(el, 'IsDataSet') === 'true') || null;
    let tableElements;
    if (datasetElement) {
        const complexType = firstChild(datasetElement, 'complexType');
        const group = complexType ? (firstChild(complexType, 'choice') || firstChild(complexType, 'sequence')) : null;
        tableElements = group ? childrenByLocalName(group, 'element') : [];
        if (target.dataSet && !options.keepName) {
            target.dataSet.dataSetName = decodeName(datasetElement.attributes.name);
            if (attr(datasetElement, 'CaseSensitive') === 'true') target.dataSet.caseSensitive = true;
            if (attr(datasetElement, 'Locale')) target.dataSet.locale = attr(datasetElement, 'Locale');
        }
        const main = attr(datasetElement, 'MainDataTable');
        if (main && target.table && !target.table.tableName) target.table._tableName = decodeName(main);
    } else {
        tableElements = rootElements;
        datasetElement = schemaElement;
    }

    const pendingExpressions = [];
    const nestedPairs = [];
    const readTable = (element, parentTable) => {
        const name = decodeName(element.attributes.name);
        const table = target.getTable(name, true);
        if (!table) return null;
        if (attr(element, 'CaseSensitive')) table.caseSensitive = attr(element, 'CaseSensitive') === 'true';
        if (attr(element, 'Locale')) table.locale = attr(element, 'Locale');
        if (parentTable) nestedPairs.push({ parentTable, childTable: table });
        const complexType = firstChild(element, 'complexType');
        if (!complexType) return table;
        const addColumn = (el, mapping) => {
            const columnName = decodeName(el.attributes.name);
            if (table.columns.contains(columnName)) return;
            const column = table.columns.add(columnName, mapXsdType(el));
            if (mapping) column.columnMapping = mapping;
            if (attr(el, 'ColumnMapping')) column.columnMapping = attr(el, 'ColumnMapping');
            const required = mapping === MappingType.Attribute || mapping === MappingType.Hidden
                ? el.attributes.use === 'required'
                : el.attributes.minOccurs !== '0';
            if (required && mapping !== MappingType.SimpleContent) column.allowNull = false;
            const maxLength = maxLengthOf(el);
            if (maxLength > 0) column.maxLength = maxLength;
            if (attr(el, 'Caption')) column.caption = attr(el, 'Caption');
            if (attr(el, 'AutoIncrement') === 'true') {
                column.autoIncrementSeed = Number(attr(el, 'AutoIncrementSeed') || 0);
                column.autoIncrementStep = Number(attr(el, 'AutoIncrementStep') || 1);
                column.autoIncrement = true;
            }
            if (attr(el, 'DateTimeMode')) column.dateTimeMode = attr(el, 'DateTimeMode');
            if (el.attributes.default !== undefined && !column.autoIncrement) {
                column.defaultValue = DataTypes.fromXmlString(el.attributes.default, column.dataType);
            }
            const expression = attr(el, 'Expression');
            if (expression) pendingExpressions.push({ column, expression });
            else if (attr(el, 'ReadOnly') === 'true') column.readOnly = true;
        };
        const simpleContent = firstChild(complexType, 'simpleContent');
        if (simpleContent) {
            const extension = firstChild(simpleContent, 'extension') || firstChild(simpleContent, 'restriction');
            const columnName = attr(simpleContent, 'ColumnName') || `${name}_Text`;
            if (!table.columns.contains(columnName)) {
                const column = table.columns.add(columnName, extension && extension.attributes.base ? DataTypes.fromXsdType(localName(extension.attributes.base)) || 'string' : 'string');
                column.columnMapping = MappingType.SimpleContent;
            }
            for (const a of extension ? childrenByLocalName(extension, 'attribute') : []) addColumn(a, MappingType.Attribute);
            return table;
        }
        const group = firstChild(complexType, 'sequence') || firstChild(complexType, 'choice') || firstChild(complexType, 'all');
        for (const el of group ? childrenByLocalName(group, 'element') : []) {
            if (firstChild(el, 'complexType')) readTable(el, table);
            else addColumn(el, null);
        }
        for (const a of childrenByLocalName(complexType, 'attribute')) addColumn(a, MappingType.Attribute);
        return table;
    };
    for (const element of tableElements) readTable(element, null);

    const tableFromXPath = (selector) => {
        const xpath = selector ? selector.attributes.xpath || '' : '';
        const name = decodeName(xpath.replace(/^\.\/\//, '').replace(/^\.\//, '').split('/').pop());
        return target.getTable(name, false);
    };
    const fieldColumns = (table, element) => childrenByLocalName(element, 'field')
        .map(field => decodeName(String(field.attributes.xpath || '').replace(/^@/, '')))
        .map(name => table.columns.find(name));

    const UniqueConstraint = require('../constraints/UniqueConstraint');
    const ForeignKeyConstraint = require('../constraints/ForeignKeyConstraint');
    const uniquesByName = new Map();
    for (const kind of ['unique', 'key']) {
        for (const element of childrenByLocalName(datasetElement, kind)) {
            const table = tableFromXPath(firstChild(element, 'selector'));
            if (!table) continue;
            const columns = fieldColumns(table, element);
            if (columns.length === 0 || columns.includes(null)) continue;
            const isPk = attr(element, 'PrimaryKey') === 'true';
            const name = attr(element, 'ConstraintName') || element.attributes.name;
            let constraint = table.constraints._findUnique(columns);
            if (!constraint) {
                constraint = new UniqueConstraint(table.constraints.contains(name) ? '' : name, columns, isPk);
                table.constraints.add(constraint);
            } else if (isPk && !constraint.isPrimaryKey) {
                table.primaryKey = columns;
                constraint = table.constraints._primaryKey();
            }
            uniquesByName.set(element.attributes.name, constraint);
        }
    }

    const relationsAdded = [];
    for (const element of childrenByLocalName(datasetElement, 'keyref')) {
        const childTable = tableFromXPath(firstChild(element, 'selector'));
        const refer = String(element.attributes.refer || '').replace(/^.*:/, '');
        const unique = uniquesByName.get(refer);
        if (!childTable || !unique || !target.canRelate) continue;
        const childColumns = fieldColumns(childTable, element);
        if (childColumns.includes(null)) continue;
        const parentColumns = unique.columns;
        const name = element.attributes.name;
        if (attr(element, 'ConstraintOnly') === 'true') {
            const fk = new ForeignKeyConstraint(name, parentColumns, childColumns);
            applyRules(fk, element);
            childTable.constraints.add(fk);
            continue;
        }
        const ds = target.dataSet;
        if (ds.relations.contains(name)) continue;
        const relation = ds.relations.add(name, parentColumns, childColumns, true);
        if (attr(element, 'IsNested') === 'true') relation.nested = true;
        const fk = relation.childKeyConstraint;
        if (fk) {
            applyRules(fk, element);
            const constraintName = attr(element, 'ConstraintName');
            if (constraintName && !childTable.constraints.contains(constraintName)) fk.constraintName = constraintName;
        }
        relationsAdded.push(relation);
    }

    if (target.canRelate) {
        for (const element of descendants(schemaElement, 'Relationship')) {
            const ds = target.dataSet;
            const name = element.attributes.name;
            if (!name || ds.relations.contains(name)) continue;
            const parent = ds.tables.get(attr(element, 'parent'));
            const child = ds.tables.get(attr(element, 'child'));
            if (!parent || !child) continue;
            const parentColumns = String(attr(element, 'parentkey') || '').split(/\s+/).filter(Boolean).map(c => parent.columns.find(decodeName(c)));
            const childColumns = String(attr(element, 'childkey') || '').split(/\s+/).filter(Boolean).map(c => child.columns.find(decodeName(c)));
            if (parentColumns.length === 0 || parentColumns.includes(null) || childColumns.includes(null)) continue;
            const relation = ds.relations.add(name, parentColumns, childColumns, false);
            if (attr(element, 'IsNested') === 'true') relation.nested = true;
        }
    }

    for (const { column, expression } of pendingExpressions) {
        try {
            column.expression = expression;
        } catch (_) {
            column._expressionText = expression;
        }
    }
    return { relationsAdded, nestedPairs };
}

function applyRules(fk, element) {
    if (attr(element, 'DeleteRule')) fk.deleteRule = attr(element, 'DeleteRule');
    if (attr(element, 'UpdateRule')) fk.updateRule = attr(element, 'UpdateRule');
    if (attr(element, 'AcceptRejectRule')) fk.acceptRejectRule = attr(element, 'AcceptRejectRule');
}

// =====================================================================
// reading data
// =====================================================================

function isMetaAttribute(name) {
    return name === 'xmlns' || name.startsWith('xmlns:') || name.startsWith('xsi:') || name.startsWith('diffgr:')
        || name.startsWith('msdata:') || name.startsWith('xml:');
}

function hasStructure(element) {
    return element.children.length > 0 || Object.keys(element.attributes).some(name => !isMetaAttribute(name));
}

function inferNestedRelation(target, parentTable, childTable) {
    const ds = target.dataSet;
    if (!ds) return null;
    const existing = ds.relations.toArray().find(r => r.parentTable === parentTable && r.childTable === childTable);
    if (existing) return existing;
    const idName = `${parentTable.tableName}_Id`;
    let parentColumn = parentTable.columns.find(idName);
    if (!parentColumn) {
        parentColumn = parentTable.columns.add(idName, 'integer');
        parentColumn.columnMapping = MappingType.Hidden;
        parentColumn.autoIncrement = true;
        for (const row of parentTable.rows._rows) {
            const value = parentColumn._nextAutoIncrement();
            if (row._current) row._current[idName] = value;
            if (row._original && row._original !== row._current) row._original[idName] = value;
        }
        parentTable._invalidateIndexes();
        parentColumn.unique = true;
        parentColumn.allowNull = false;
    }
    let childColumn = childTable.columns.find(idName);
    if (!childColumn) {
        childColumn = childTable.columns.add(idName, 'integer');
        childColumn.columnMapping = MappingType.Hidden;
    }
    const relation = ds.relations.add(`${parentTable.tableName}_${childTable.tableName}`, parentColumn, childColumn, true);
    relation.nested = true;
    return relation;
}

function readRowsInto(target, container, options) {
    const { infer, state } = options;
    const added = [];
    const readRow = (element, table, parentRow, parentRelation) => {
        const record = {};
        const nestedElements = [];
        for (const [name, value] of Object.entries(element.attributes)) {
            if (isMetaAttribute(name)) continue;
            const columnName = decodeName(name);
            let column = table.columns.find(columnName);
            if (!column && infer) {
                column = table.columns.add(columnName, 'string');
                column.columnMapping = MappingType.Attribute;
            }
            if (column && !column.isComputed) record[column.columnName] = DataTypes.fromXmlString(value, column.dataType);
        }
        for (const child of element.children) {
            const childName = decodeName(child.name);
            const childTable = target.getTable(childName, false);
            const isNestedTable = childTable && childTable !== table
                ? true
                : (!table.columns.contains(childName) && infer && hasStructure(child));
            if (isNestedTable) {
                nestedElements.push(child);
                continue;
            }
            let column = table.columns.find(childName);
            if (!column && infer) column = table.columns.add(childName, 'string');
            if (column && !column.isComputed) {
                record[column.columnName] = child.text === '' && child.children.length === 0 && column.dataType !== 'string'
                    ? null
                    : DataTypes.fromXmlString(child.text, column.dataType);
            }
        }
        if (element.text && element.text.trim() !== '' && element.children.length === 0) {
            let column = table.columns.toArray().find(c => c.columnMapping === MappingType.SimpleContent);
            if (!column && infer && table.columns.count === 0) {
                column = table.columns.add(`${table.tableName}_Text`, 'string');
                column.columnMapping = MappingType.SimpleContent;
            }
            if (column) record[column.columnName] = DataTypes.fromXmlString(element.text, column.dataType);
        }
        if (parentRow && parentRelation) {
            parentRelation.childColumns.forEach((column, i) => {
                if (record[column.columnName] === undefined || record[column.columnName] === null) {
                    record[column.columnName] = parentRow._readValue(parentRelation.parentColumns[i], 'current');
                }
            });
        }
        const full = { ...table._createDefaultRecord(), ...record };
        const row = new table._RowClass(table, undefined, true);
        if (state === DataRowState.UNCHANGED) table._attachRow(row, full, full, undefined, DataRowAction.Add, true);
        else table._attachRow(row, full, null, undefined, DataRowAction.Add, true);
        added.push({ element, row });
        for (const child of nestedElements) {
            const childName = decodeName(child.name);
            let childTable = target.getTable(childName, false);
            if (!childTable) {
                if (!infer || !target.canRelate) continue;
                childTable = target.getTable(childName, true);
            }
            let relation = target.canRelate
                ? (target.dataSet.relations.toArray().find(r => r.nested && r.parentTable === table && r.childTable === childTable)
                    || target.dataSet.relations.toArray().find(r => r.parentTable === table && r.childTable === childTable))
                : null;
            if (!relation && infer) relation = inferNestedRelation(target, table, childTable);
            readRow(child, childTable, row, relation);
        }
        return row;
    };

    for (const element of container.children) {
        const name = localName(element.name);
        if (name === 'schema') continue;
        const tableName = decodeName(element.name);
        let table = target.getTable(tableName, false);
        if (!table && infer) table = target.getTable(tableName, true);
        if (!table) continue;
        readRow(element, table, null, null);
    }
    return added;
}

function readDiffGram(target, doc, options) {
    const dataSection = doc.children.find(child => !child.name.startsWith('diffgr:') && localName(child.name) !== 'schema');
    const beforeSection = doc.children.find(child => localName(child.name) === 'before' && child.name.includes(':'));
    const errorsSection = doc.children.find(child => localName(child.name) === 'errors' && child.name.includes(':'));
    const toRecord = (table, element) => {
        const record = {};
        for (const [name, value] of Object.entries(element.attributes)) {
            if (isMetaAttribute(name)) continue;
            const column = table.columns.find(decodeName(name));
            if (column && !column.isComputed) record[column.columnName] = DataTypes.fromXmlString(value, column.dataType);
        }
        for (const child of element.children) {
            const column = table.columns.find(decodeName(child.name));
            if (column && !column.isComputed) record[column.columnName] = DataTypes.fromXmlString(child.text, column.dataType);
        }
        const simple = table.columns.toArray().find(c => c.columnMapping === MappingType.SimpleContent);
        if (simple && element.children.length === 0 && element.text.trim() !== '') {
            record[simple.columnName] = DataTypes.fromXmlString(element.text, simple.dataType);
        }
        return { ...table._createDefaultRecord(), ...record };
    };

    const before = new Map();
    if (beforeSection) {
        for (const element of beforeSection.children) {
            const table = target.getTable(decodeName(element.name), false);
            if (table) before.set(element.attributes['diffgr:id'], { table, record: toRecord(table, element) });
        }
    }
    const rowsById = new Map();
    const walk = (container) => {
        for (const element of container.children) {
            const table = target.getTable(decodeName(element.name), false);
            if (!table) continue;
            const id = element.attributes['diffgr:id'];
            const hasChanges = element.attributes['diffgr:hasChanges'];
            const current = toRecord(table, element);
            const row = new table._RowClass(table, undefined, true);
            if (hasChanges === 'inserted') {
                table._attachRow(row, current, null, undefined, DataRowAction.Add, false);
            } else if (hasChanges === 'modified' && before.has(id)) {
                table._attachRow(row, current, before.get(id).record, undefined, DataRowAction.Add, false);
            } else {
                table._attachRow(row, current, current, undefined, DataRowAction.Add, false);
            }
            before.delete(id);
            if (id) rowsById.set(id, row);
            const nested = element.children.filter(child => target.getTable(decodeName(child.name), false));
            if (nested.length > 0) walk({ children: nested });
        }
    };
    if (dataSection) walk(dataSection);
    for (const [id, { table, record }] of before) {
        const row = new table._RowClass(table, undefined, true);
        table._attachRow(row, null, record, undefined, DataRowAction.Add, false);
        rowsById.set(id, row);
    }
    if (errorsSection) {
        for (const element of errorsSection.children) {
            const row = rowsById.get(element.attributes['diffgr:id']);
            if (!row) continue;
            if (element.attributes['diffgr:Error']) row.rowError = element.attributes['diffgr:Error'];
            for (const child of element.children) {
                const column = row._table.columns.find(decodeName(child.name));
                if (column && child.attributes['diffgr:Error']) row.setColumnError(column, child.attributes['diffgr:Error']);
            }
        }
    }
    return rowsById.size;
}

function withLoad(tables, fn) {
    for (const table of tables) table._suspendEnforce += 1;
    let result;
    try {
        result = fn();
    } finally {
        for (const table of tables) table._suspendEnforce -= 1;
    }
    for (const table of tables) {
        for (const constraint of table.constraints._uniques()) constraint._rebuild();
        if (table._shouldEnforceConstraints()) {
            const error = table._validateAllRows(false);
            if (error) throw error;
        }
    }
    return result;
}

function resolveReadMode(target, doc, mode) {
    const normalized = XmlReadMode.normalize(mode, XmlReadMode.Auto);
    const isDiffGram = localName(doc.name) === 'diffgram';
    if (normalized !== XmlReadMode.Auto) {
        if (normalized === XmlReadMode.Fragment) return XmlReadMode.ReadSchema;
        if (normalized === XmlReadMode.InferTypedSchema) return XmlReadMode.InferSchema;
        return normalized;
    }
    if (isDiffGram) return XmlReadMode.DiffGram;
    const hasSchema = findSchemaElement(doc) !== null;
    const hasTables = target.tables().some(table => table.columns.count > 0);
    return hasSchema || hasTables ? XmlReadMode.ReadSchema : XmlReadMode.InferSchema;
}

function readXmlInto(target, source, mode, options = {}) {
    const doc = parse(loadSource(source));
    const resolved = resolveReadMode(target, doc, mode);
    const allTables = () => target.tables();

    if (resolved === XmlReadMode.DiffGram) {
        const schema = findSchemaElement(doc);
        if (schema) readSchemaInto(target, schema, { keepName: true });
        if (!options.schemaOnly) withLoad(allTables(), () => readDiffGram(target, doc, options));
        return resolved;
    }
    const schema = resolved === XmlReadMode.ReadSchema ? findSchemaElement(doc) : null;
    if (schema) readSchemaInto(target, schema, {});
    if (resolved === XmlReadMode.InferSchema && target.dataSet && target.dataSet.tables.count === 0) {
        target.dataSet.dataSetName = decodeName(doc.name);
    }
    const infer = resolved === XmlReadMode.InferSchema;
    if (options.schemaOnly) {
        if (infer) {
            const DataSet = require('../DataSet');
            const scratch = new DataSet(target.dataSet.dataSetName);
            readRowsInto(dataSetTarget(scratch), doc, { infer: true, state: DataRowState.ADDED });
            mergeInferredSchema(target.dataSet, scratch);
        }
        return resolved;
    }
    let container = doc;
    if (target.table && !target.dataSet && localName(doc.name) !== 'schema') {
        const own = target.getTable(decodeName(doc.name), false);
        if (own && !doc.children.some(child => target.getTable(decodeName(child.name), false))) {
            container = { children: [doc] };
        }
    }
    if (infer) {
        readRowsInto(target, container, { infer: true, state: DataRowState.ADDED });
        for (const table of allTables()) table._notifyChanged();
    } else {
        withLoad(allTables(), () => readRowsInto(target, container, { infer: false, state: DataRowState.ADDED }));
    }
    return resolved;
}

function mergeInferredSchema(dataSet, scratch) {
    for (const table of scratch.tables) {
        const existing = dataSet.tables.get(table.tableName);
        if (!existing) {
            dataSet.tables.add(table.clone());
            continue;
        }
        for (const column of table.columns) {
            if (!existing.columns.contains(column.columnName)) existing.columns.add(column.clone());
        }
    }
    for (const relation of scratch.relations) {
        if (dataSet.relations.contains(relation.relationName)) continue;
        const parent = dataSet.tables.get(relation.parentTable.tableName);
        const child = dataSet.tables.get(relation.childTable.tableName);
        const rel = dataSet.relations.add(relation.relationName,
            relation.parentColumns.map(c => parent.columns.get(c.columnName)),
            relation.childColumns.map(c => child.columns.get(c.columnName)), true);
        rel.nested = relation.nested;
    }
}

// =====================================================================
// public API
// =====================================================================

function writeTableXml(table, options = {}) {
    const ctx = tableContext(table, options);
    return writeData(ctx, { ...options, mode: XmlWriteMode.normalize(options.mode, XmlWriteMode.IgnoreSchema) });
}

function writeDataSetXml(dataSet, options = {}) {
    return writeData(dataSetContext(dataSet), { ...options, mode: XmlWriteMode.normalize(options.mode, XmlWriteMode.IgnoreSchema) });
}

function writeTableSchema(table, options = {}) {
    const schema = writeSchema(tableContext(table, options));
    return options.declaration === false ? schema : `<?xml version="1.0" standalone="yes"?>\n${schema}`;
}

function writeDataSetSchema(dataSet, options = {}) {
    const schema = writeSchema(dataSetContext(dataSet));
    return options.declaration === false ? schema : `<?xml version="1.0" standalone="yes"?>\n${schema}`;
}

function readDataSetXml(dataSet, source, mode, options = {}) {
    return readXmlInto(dataSetTarget(dataSet), source, mode, options);
}

function readTableXml(table, source, mode) {
    const target = table.dataSet ? restrictTarget(dataSetTarget(table.dataSet), table) : tableTarget(table);
    return readXmlInto(target, source, mode, {});
}

function restrictTarget(target, table) {
    return {
        ...target,
        getTable(name, create) {
            const found = target.getTable(name, false);
            if (found === table) return table;
            if (found) return found.columns.count > 0 ? null : found;
            return create && !table.tableName ? Object.assign(table, { _tableName: name }) : null;
        },
        tables: () => [table]
    };
}

function readDataSetSchema(dataSet, source) {
    const doc = parse(loadSource(source));
    const schema = findSchemaElement(doc);
    if (!schema) throw new SchemaMismatchError('The XML does not contain an XSD schema.');
    readSchemaInto(dataSetTarget(dataSet), schema, {});
}

function readTableSchema(table, source) {
    const doc = parse(loadSource(source));
    const schema = findSchemaElement(doc);
    if (!schema) throw new SchemaMismatchError('The XML does not contain an XSD schema.');
    const dsElement = childrenByLocalName(schema, 'element').find(el => attr(el, 'IsDataSet') === 'true');
    const main = dsElement ? attr(dsElement, 'MainDataTable') : null;
    readSchemaInto(tableTarget(table, main ? decodeName(main) : null), schema, {});
}

module.exports = {
    NS_DIFFGR,
    NS_MSDATA,
    encodeName,
    normalizeWriteOptions,
    output,
    readDataSetSchema,
    readDataSetXml,
    readTableSchema,
    readTableXml,
    writeDataSetSchema,
    writeDataSetXml,
    writeTableSchema,
    writeTableXml
};
