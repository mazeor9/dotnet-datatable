'use strict';

const { TypeMismatchError } = require('../errors');

/**
 * Central type system. Every DataColumn has a canonical `dataType` name that maps to
 * a descriptor with conversion, comparison and XML/XSD metadata.
 *
 * Canonical names
 *  - JavaScript-oriented (2.x compatible): string, number, integer, bigint, boolean,
 *    date, json, object, array, buffer, any
 *  - .NET-precise: byte, sbyte, int16, int32, uint16, uint32, uint64, single, decimal,
 *    char, guid, timespan
 *
 * Accepted inputs for a type: a canonical name, a .NET type name ('System.Int32',
 * 'Int32'), a C#/SQL alias ('int', 'nvarchar', 'bit'...) or a JS constructor
 * (String, Number, Boolean, Date, BigInt, Object, Array, Buffer).
 */

const isBuffer = (value) => typeof Buffer !== 'undefined' && Buffer.isBuffer(value);

function fail(columnName, expected, value) {
    const where = columnName ? ` for column '${columnName}'` : '';
    let shown;
    try {
        shown = typeof value === 'string' ? `'${value}'` : String(value);
    } catch (_) {
        shown = typeof value;
    }
    throw new TypeMismatchError(`Type mismatch${where}: expected ${expected}, got ${shown}`);
}

function toNumber(value, columnName, expected = 'number') {
    if (typeof value === 'number') {
        if (Number.isNaN(value)) fail(columnName, expected, value);
        return value;
    }
    if (typeof value === 'bigint') return Number(value);
    if (typeof value === 'boolean') return value ? 1 : 0;
    if (value instanceof Date) return value.getTime();
    const num = Number(value);
    if (Number.isNaN(num) || (typeof value === 'object' && value !== null)) fail(columnName, expected, value);
    return num;
}

function integerType(name, netName, xsd, min, max) {
    return {
        name,
        kind: 'integer',
        netName,
        xsd,
        coerce(value, columnName) {
            const num = toNumber(value, columnName, name);
            if (!Number.isInteger(num)) fail(columnName, name, value);
            if ((min !== undefined && num < min) || (max !== undefined && num > max)) {
                throw new TypeMismatchError(
                    `Value ${num} for column '${columnName || ''}' is out of range for ${netName} (${min}..${max})`
                );
            }
            return num;
        }
    };
}

const GUID_RE = /^\{?([0-9a-f]{8})-?([0-9a-f]{4})-?([0-9a-f]{4})-?([0-9a-f]{4})-?([0-9a-f]{12})\}?$/i;

const TYPES = {
    any: {
        name: 'any', kind: 'any', netName: 'System.Object', xsd: 'xs:anyType',
        coerce: (value) => value
    },
    string: {
        name: 'string', kind: 'string', netName: 'System.String', xsd: 'xs:string',
        coerce(value) {
            if (value instanceof Date) return value.toISOString();
            if (typeof value === 'object' && value !== null && !isBuffer(value)) {
                try { return JSON.stringify(value); } catch (_) { return String(value); }
            }
            return String(value);
        }
    },
    char: {
        name: 'char', kind: 'string', netName: 'System.Char', xsd: 'xs:string',
        coerce(value, columnName) {
            const text = typeof value === 'number' ? String.fromCharCode(value) : String(value);
            if (text.length !== 1) fail(columnName, 'char (single character)', value);
            return text;
        }
    },
    guid: {
        name: 'guid', kind: 'string', netName: 'System.Guid', xsd: 'xs:string',
        coerce(value, columnName) {
            const match = GUID_RE.exec(String(value).trim());
            if (!match) fail(columnName, 'guid', value);
            return `${match[1]}-${match[2]}-${match[3]}-${match[4]}-${match[5]}`.toLowerCase();
        }
    },
    number: {
        name: 'number', kind: 'number', netName: 'System.Double', xsd: 'xs:double',
        coerce: (value, columnName) => toNumber(value, columnName, 'number')
    },
    single: {
        name: 'single', kind: 'number', netName: 'System.Single', xsd: 'xs:float',
        coerce: (value, columnName) => Math.fround(toNumber(value, columnName, 'single'))
    },
    decimal: {
        name: 'decimal', kind: 'number', netName: 'System.Decimal', xsd: 'xs:decimal',
        coerce: (value, columnName) => toNumber(value, columnName, 'decimal')
    },
    integer: integerType('integer', 'System.Int64', 'xs:long', Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER),
    byte: integerType('byte', 'System.Byte', 'xs:unsignedByte', 0, 255),
    sbyte: integerType('sbyte', 'System.SByte', 'xs:byte', -128, 127),
    int16: integerType('int16', 'System.Int16', 'xs:short', -32768, 32767),
    int32: integerType('int32', 'System.Int32', 'xs:int', -2147483648, 2147483647),
    uint16: integerType('uint16', 'System.UInt16', 'xs:unsignedShort', 0, 65535),
    uint32: integerType('uint32', 'System.UInt32', 'xs:unsignedInt', 0, 4294967295),
    bigint: {
        name: 'bigint', kind: 'bigint', netName: 'System.Int64', xsd: 'xs:long',
        coerce(value, columnName) {
            if (typeof value === 'bigint') return value;
            try {
                if (typeof value === 'number' && !Number.isInteger(value)) fail(columnName, 'bigint', value);
                return BigInt(typeof value === 'string' ? value.trim() : value);
            } catch (error) {
                if (error instanceof TypeMismatchError) throw error;
                return fail(columnName, 'bigint', value);
            }
        }
    },
    uint64: {
        name: 'uint64', kind: 'bigint', netName: 'System.UInt64', xsd: 'xs:unsignedLong',
        coerce(value, columnName) {
            const big = TYPES.bigint.coerce(value, columnName);
            if (big < 0n || big > 18446744073709551615n) {
                throw new TypeMismatchError(`Value ${big} for column '${columnName || ''}' is out of range for System.UInt64`);
            }
            return big;
        }
    },
    boolean: {
        name: 'boolean', kind: 'boolean', netName: 'System.Boolean', xsd: 'xs:boolean',
        coerce(value, columnName) {
            if (typeof value === 'boolean') return value;
            if (typeof value === 'number') return value !== 0;
            if (typeof value === 'bigint') return value !== 0n;
            if (typeof value === 'string') {
                const lower = value.trim().toLowerCase();
                if (['true', '1', 'yes', 'y', 'on'].includes(lower)) return true;
                if (['false', '0', 'no', 'n', 'off'].includes(lower)) return false;
            }
            return fail(columnName, 'boolean', value);
        }
    },
    date: {
        name: 'date', kind: 'date', netName: 'System.DateTime', xsd: 'xs:dateTime',
        coerce(value, columnName) {
            if (value instanceof Date) {
                if (Number.isNaN(value.getTime())) fail(columnName, 'date', 'Invalid Date');
                return value;
            }
            if (typeof value === 'boolean' || (typeof value === 'object' && value !== null)) fail(columnName, 'date', value);
            const date = new Date(typeof value === 'bigint' ? Number(value) : value);
            if (Number.isNaN(date.getTime())) fail(columnName, 'date', value);
            return date;
        }
    },
    timespan: {
        name: 'timespan', kind: 'number', netName: 'System.TimeSpan', xsd: 'xs:duration',
        coerce: (value, columnName) => toNumber(value, columnName, 'timespan (milliseconds)')
    },
    json: {
        name: 'json', kind: 'json', netName: 'System.Object', xsd: 'xs:string',
        coerce(value, columnName) {
            if (typeof value === 'string') {
                try { return JSON.parse(value); } catch (_) { return fail(columnName, 'json', value); }
            }
            return value;
        }
    },
    object: {
        name: 'object', kind: 'object', netName: 'System.Object', xsd: 'xs:anyType',
        coerce(value, columnName) {
            if (value && typeof value === 'object' && !Array.isArray(value)) return value;
            if (typeof value === 'string') {
                try {
                    const parsed = JSON.parse(value);
                    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) return parsed;
                } catch (_) { /* fall through */ }
            }
            return fail(columnName, 'object', value);
        }
    },
    array: {
        name: 'array', kind: 'array', netName: 'System.Array', xsd: 'xs:string',
        coerce(value, columnName) {
            if (Array.isArray(value)) return value;
            if (typeof value === 'string') {
                try {
                    const parsed = JSON.parse(value);
                    if (Array.isArray(parsed)) return parsed;
                } catch (_) { /* fall through */ }
            }
            return fail(columnName, 'array', value);
        }
    },
    buffer: {
        name: 'buffer', kind: 'buffer', netName: 'System.Byte[]', xsd: 'xs:base64Binary',
        coerce(value, columnName) {
            if (isBuffer(value)) return value;
            if (typeof Buffer === 'undefined') return value;
            if (value instanceof Uint8Array || Array.isArray(value)) return Buffer.from(value);
            if (value instanceof ArrayBuffer) return Buffer.from(new Uint8Array(value));
            if (typeof value === 'string') return Buffer.from(value, /^[A-Za-z0-9+/]*={0,2}$/.test(value) && value.length % 4 === 0 ? 'base64' : 'utf8');
            return fail(columnName, 'buffer', value);
        }
    }
};

// Legacy no-op types produced by some providers.
TYPES.null = { ...TYPES.any, name: 'null' };
TYPES.undefined = { ...TYPES.any, name: 'undefined' };

const ALIASES = {
    // JS / SQL aliases (kept identical to 2.x TypeMapper)
    bool: 'boolean',
    bit: 'boolean',
    int: 'integer',
    int2: 'integer',
    int4: 'integer',
    int8: 'bigint',
    long: 'bigint',
    double: 'number',
    numeric: 'number',
    float: 'number',
    real: 'number',
    money: 'decimal',
    datetime: 'date',
    datetime2: 'date',
    timestamp: 'date',
    timestamptz: 'date',
    varchar: 'string',
    nvarchar: 'string',
    text: 'string',
    str: 'string',
    blob: 'buffer',
    bytea: 'buffer',
    binary: 'buffer',
    varbinary: 'buffer',
    uuid: 'guid',
    uniqueidentifier: 'guid',
    // C# keywords
    short: 'int16',
    ushort: 'uint16',
    uint: 'uint32',
    ulong: 'uint64',
    // .NET type names (with or without the System. prefix)
    'system.string': 'string',
    'system.char': 'char',
    'system.boolean': 'boolean',
    'system.byte': 'byte',
    'system.sbyte': 'sbyte',
    'system.int16': 'int16',
    'system.int32': 'int32',
    'system.int64': 'bigint',
    'system.uint16': 'uint16',
    'system.uint32': 'uint32',
    'system.uint64': 'uint64',
    'system.single': 'single',
    'system.double': 'number',
    'system.decimal': 'decimal',
    'system.datetime': 'date',
    'system.datetimeoffset': 'date',
    'system.dateonly': 'date',
    'system.timespan': 'timespan',
    'system.guid': 'guid',
    'system.byte[]': 'buffer',
    'system.object': 'any',
    'system.array': 'array',
    boolean_: 'boolean'
};
for (const key of Object.keys(ALIASES)) {
    if (key.startsWith('system.')) {
        ALIASES[key.slice(7)] = ALIASES[key];
    }
}
ALIASES['byte[]'] = 'buffer';
delete ALIASES.object; // 'object' is a canonical type of its own
delete ALIASES.string;
delete ALIASES.decimal;
delete ALIASES.single;
delete ALIASES.byte;
delete ALIASES.sbyte;
delete ALIASES.char;
delete ALIASES.guid;
delete ALIASES.timespan;
delete ALIASES.int16;
delete ALIASES.int32;
delete ALIASES.uint16;
delete ALIASES.uint32;
delete ALIASES.uint64;
delete ALIASES.boolean;
delete ALIASES.array;
ALIASES.int64 = 'bigint';
ALIASES.datetimeoffset = 'date';

const CONSTRUCTORS = new Map([
    [String, 'string'],
    [Number, 'number'],
    [Boolean, 'boolean'],
    [Date, 'date'],
    [Object, 'object'],
    [Array, 'array']
]);
if (typeof BigInt !== 'undefined') CONSTRUCTORS.set(BigInt, 'bigint');
if (typeof Buffer !== 'undefined') CONSTRUCTORS.set(Buffer, 'buffer');

/**
 * Returns the canonical type name for any accepted type input.
 * Unknown names are returned lower-cased and treated as 'any'.
 */
function normalizeType(type) {
    if (type === null || type === undefined || type === '') {
        return 'any';
    }
    if (typeof type === 'function') {
        return CONSTRUCTORS.get(type) || 'any';
    }
    if (typeof type === 'object' && type.name) {
        return normalizeType(type.name);
    }
    const text = String(type).trim();
    const lower = text.toLowerCase().replace(/,.*$/, '').trim();
    if (TYPES[lower]) return lower;
    if (ALIASES[lower]) return ALIASES[lower];
    return lower;
}

function getType(type) {
    return TYPES[normalizeType(type)] || TYPES.any;
}

/**
 * Strict conversion used when assigning a value to a column.
 * Throws TypeMismatchError when the value cannot be converted.
 */
function coerce(value, type, columnName) {
    if (value === null || value === undefined) {
        return value;
    }
    return getType(type).coerce(value, columnName);
}

/**
 * Lenient conversion: returns the converted value or, on failure, the original value.
 */
function tryCoerce(value, type) {
    try {
        return coerce(value, type);
    } catch (_) {
        return value;
    }
}

function isNumericType(type) {
    const kind = getType(type).kind;
    return kind === 'number' || kind === 'integer' || kind === 'bigint';
}

function isIntegerType(type) {
    const kind = getType(type).kind;
    return kind === 'integer' || kind === 'bigint';
}

/** Two DataTypes are considered compatible for relations / merges. */
function areCompatible(a, b) {
    const ta = getType(a);
    const tb = getType(b);
    if (ta.kind === 'any' || tb.kind === 'any') return true;
    if (ta.name === tb.name) return true;
    const numeric = new Set(['number', 'integer', 'bigint']);
    if (numeric.has(ta.kind) && numeric.has(tb.kind)) return true;
    return ta.kind === tb.kind;
}

const collators = new Map();
function getCollator(locale, caseSensitive) {
    const key = `${locale || ''}|${caseSensitive ? 1 : 0}`;
    let collator = collators.get(key);
    if (!collator) {
        collator = new Intl.Collator(locale || undefined, {
            sensitivity: caseSensitive ? 'variant' : 'accent',
            usage: 'sort'
        });
        collators.set(key, collator);
    }
    return collator;
}

function rank(value) {
    if (value === null || value === undefined) return 0;
    if (typeof value === 'boolean') return 1;
    if (typeof value === 'number' || typeof value === 'bigint') return 2;
    if (value instanceof Date) return 3;
    if (typeof value === 'string') return 4;
    if (isBuffer(value)) return 5;
    return 6;
}

/**
 * Compares two values the way a DataView / Select sort does:
 * null (DBNull) sorts first, numbers numerically, dates chronologically,
 * strings with the table CaseSensitive / Locale settings.
 * @returns {number} negative, 0 or positive
 */
function compare(a, b, options = {}) {
    if (a === b) return 0;
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull || bNull) return aNull && bNull ? 0 : (aNull ? -1 : 1);

    const ta = typeof a;
    const tb = typeof b;
    if ((ta === 'number' || ta === 'bigint') && (tb === 'number' || tb === 'bigint')) {
        if (ta === tb) return a < b ? -1 : (a > b ? 1 : 0);
        return Number(a) < Number(b) ? -1 : (Number(a) > Number(b) ? 1 : 0);
    }
    if (a instanceof Date && b instanceof Date) return a.getTime() - b.getTime();
    if (ta === 'string' && tb === 'string') {
        return getCollator(options.locale, options.caseSensitive === true).compare(a, b);
    }
    if (ta === 'boolean' && tb === 'boolean') return (a ? 1 : 0) - (b ? 1 : 0);
    if (isBuffer(a) && isBuffer(b)) return Buffer.compare(a, b);
    const ra = rank(a);
    const rb = rank(b);
    if (ra !== rb) return ra - rb;
    const sa = safeString(a);
    const sb = safeString(b);
    return sa < sb ? -1 : (sa > sb ? 1 : 0);
}

function safeString(value) {
    if (value && typeof value === 'object') {
        try { return JSON.stringify(value, jsonReplacer); } catch (_) { return String(value); }
    }
    return String(value);
}

/** Value equality used for change detection and unique checks. */
function equals(a, b, options = {}) {
    if (a === b) return true;
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull || bNull) return aNull && bNull;
    if (a instanceof Date && b instanceof Date) return a.getTime() === b.getTime();
    if (isBuffer(a) && isBuffer(b)) return a.equals(b);
    if (typeof a === 'string' && typeof b === 'string' && options.caseSensitive === false) {
        return getCollator(options.locale, false).compare(a, b) === 0;
    }
    if ((typeof a === 'bigint' && typeof b === 'number') || (typeof a === 'number' && typeof b === 'bigint')) {
        return Number(a) === Number(b);
    }
    if (typeof a === 'object' && typeof b === 'object') {
        return safeString(a) === safeString(b);
    }
    return false;
}

/**
 * Serializes a value into a string usable as a Map key (indexes, relations, distinct).
 * Strings are lower-cased when `caseSensitive` is false.
 */
function keyOf(value, caseSensitive = true) {
    if (value === null || value === undefined) return '\u0000null';
    switch (typeof value) {
        case 'string': return `s:${caseSensitive ? value : value.toLowerCase()}`;
        case 'number': return `n:${Object.is(value, -0) ? 0 : value}`;
        case 'bigint': return `n:${value.toString()}`;
        case 'boolean': return value ? 'b:1' : 'b:0';
        default:
            if (value instanceof Date) return `d:${value.getTime()}`;
            if (isBuffer(value)) return `x:${value.toString('base64')}`;
            return `j:${safeString(value)}`;
    }
}

function keyOfValues(values, caseSensitive = true) {
    if (values.length === 1) return keyOf(values[0], caseSensitive);
    let key = '';
    for (let i = 0; i < values.length; i++) {
        key += (i ? '\u0001' : '') + keyOf(values[i], caseSensitive);
    }
    return key;
}

function jsonReplacer(_key, item) {
    if (typeof item === 'bigint') return { $type: 'bigint', value: item.toString() };
    if (isBuffer(item)) return { $type: 'buffer', value: item.toString('base64') };
    return item;
}

/** Shallow-clones mutable values (Date, Buffer, arrays, plain objects). */
function cloneValue(value) {
    if (value === null || typeof value !== 'object') return value;
    if (value instanceof Date) return new Date(value.getTime());
    if (isBuffer(value)) return Buffer.from(value);
    if (Array.isArray(value)) return value.map(cloneValue);
    const proto = Object.getPrototypeOf(value);
    if (proto === Object.prototype || proto === null) {
        const copy = {};
        for (const key of Object.keys(value)) copy[key] = cloneValue(value[key]);
        return copy;
    }
    return value;
}

/** Infers a canonical type from a sample value. */
function inferValueType(value) {
    if (value === null) return 'null';
    if (value === undefined) return 'undefined';
    if (value instanceof Date) return 'date';
    if (isBuffer(value)) return 'buffer';
    if (Array.isArray(value)) return 'array';
    if (typeof value === 'bigint') return 'bigint';
    if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number';
    if (typeof value === 'object') return 'object';
    return typeof value;
}

// ---- XML helpers -------------------------------------------------------------

const XSD_TO_TYPE = {
    'xs:string': 'string',
    'xs:normalizedString': 'string',
    'xs:token': 'string',
    'xs:anyURI': 'string',
    'xs:boolean': 'boolean',
    'xs:int': 'int32',
    'xs:integer': 'integer',
    'xs:long': 'bigint',
    'xs:short': 'int16',
    'xs:byte': 'sbyte',
    'xs:unsignedByte': 'byte',
    'xs:unsignedShort': 'uint16',
    'xs:unsignedInt': 'uint32',
    'xs:unsignedLong': 'uint64',
    'xs:double': 'number',
    'xs:float': 'single',
    'xs:decimal': 'decimal',
    'xs:dateTime': 'date',
    'xs:date': 'date',
    'xs:duration': 'timespan',
    'xs:base64Binary': 'buffer',
    'xs:hexBinary': 'buffer',
    'xs:anyType': 'any'
};

function fromXsdType(xsdType) {
    if (!xsdType) return 'string';
    const local = String(xsdType).replace(/^[^:]+:/, 'xs:');
    return XSD_TO_TYPE[local] || 'string';
}

/** Formats a value as XML text for the given column type. */
function toXmlString(value, type) {
    if (value === null || value === undefined) return null;
    const kind = getType(type).kind;
    if (value instanceof Date) return value.toISOString();
    if (isBuffer(value)) return value.toString('base64');
    if (typeof value === 'boolean') return value ? 'true' : 'false';
    if (kind === 'json' || kind === 'object' || kind === 'array' || (typeof value === 'object')) {
        return safeString(value);
    }
    return String(value);
}

/** Parses XML text into a value of the given column type. */
function fromXmlString(text, type) {
    if (text === null || text === undefined) return null;
    const descriptor = getType(type);
    switch (descriptor.kind) {
        case 'any':
        case 'string':
            return descriptor.name === 'any' ? text : descriptor.coerce(text);
        case 'buffer':
            return Buffer.from(text, 'base64');
        default:
            return descriptor.coerce(text);
    }
}

module.exports = {
    TYPES,
    areCompatible,
    cloneValue,
    coerce,
    compare,
    equals,
    fromXmlString,
    fromXsdType,
    getCollator,
    getType,
    inferValueType,
    isBuffer,
    isIntegerType,
    isNumericType,
    jsonReplacer,
    keyOf,
    keyOfValues,
    normalizeType,
    toXmlString,
    tryCoerce
};
