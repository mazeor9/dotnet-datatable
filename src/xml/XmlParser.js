'use strict';

const { DataTableError } = require('../errors');

/**
 * Small, dependency-free XML parser producing a lightweight element tree:
 *   { name, attributes: { [qname]: value }, children: Element[], text }
 * Supports the XML declaration, comments, processing instructions, CDATA, DOCTYPE
 * (skipped), character / predefined entity references and self-closing tags. It is meant
 * for the XML written by DataSet.WriteXml (data, inline XSD and DiffGrams).
 */
class XmlParseError extends DataTableError {}

const ENTITIES = { lt: '<', gt: '>', amp: '&', quot: '"', apos: '\'' };

function decodeEntities(text) {
    return text.replace(/&(#x[0-9a-fA-F]+|#[0-9]+|[a-zA-Z]+);/g, (match, code) => {
        if (code[0] === '#') {
            const n = code[1] === 'x' || code[1] === 'X' ? parseInt(code.slice(2), 16) : parseInt(code.slice(1), 10);
            return Number.isFinite(n) ? String.fromCodePoint(n) : match;
        }
        return Object.prototype.hasOwnProperty.call(ENTITIES, code) ? ENTITIES[code] : match;
    });
}

function parse(xml) {
    const text = String(xml).replace(/^﻿/, '');
    let pos = 0;
    const root = { name: '#document', attributes: {}, children: [], text: '' };
    const stack = [root];

    const error = (message) => new XmlParseError(`XML parse error at position ${pos}: ${message}`);

    while (pos < text.length) {
        const lt = text.indexOf('<', pos);
        if (lt === -1) {
            appendText(stack[stack.length - 1], text.slice(pos));
            break;
        }
        if (lt > pos) {
            appendText(stack[stack.length - 1], text.slice(pos, lt));
        }
        pos = lt;
        if (text.startsWith('<!--', pos)) {
            const end = text.indexOf('-->', pos + 4);
            if (end === -1) throw error('unterminated comment');
            pos = end + 3;
        } else if (text.startsWith('<![CDATA[', pos)) {
            const end = text.indexOf(']]>', pos + 9);
            if (end === -1) throw error('unterminated CDATA section');
            stack[stack.length - 1].text += text.slice(pos + 9, end);
            stack[stack.length - 1]._hasText = true;
            pos = end + 3;
        } else if (text.startsWith('<?', pos)) {
            const end = text.indexOf('?>', pos + 2);
            if (end === -1) throw error('unterminated processing instruction');
            pos = end + 2;
        } else if (text.startsWith('<!', pos)) {
            let depth = 0;
            let i = pos + 2;
            for (; i < text.length; i++) {
                if (text[i] === '[') depth++;
                else if (text[i] === ']') depth--;
                else if (text[i] === '>' && depth <= 0) break;
            }
            pos = i + 1;
        } else if (text.startsWith('</', pos)) {
            const end = text.indexOf('>', pos);
            if (end === -1) throw error('unterminated end tag');
            const name = text.slice(pos + 2, end).trim();
            const current = stack.pop();
            if (!current || current.name !== name) {
                throw error(`unexpected end tag </${name}>`);
            }
            pos = end + 1;
        } else {
            const match = /^<([^\s/>]+)/.exec(text.slice(pos, pos + 512));
            if (!match) throw error('invalid start tag');
            const element = { name: match[1], attributes: {}, children: [], text: '' };
            pos += match[0].length;
            const attrRe = /\s*([^\s=/>]+)\s*=\s*("([^"]*)"|'([^']*)')/y;
            for (;;) {
                attrRe.lastIndex = pos;
                const attr = attrRe.exec(text);
                if (!attr) break;
                element.attributes[attr[1]] = decodeEntities(attr[3] !== undefined ? attr[3] : attr[4]);
                pos = attrRe.lastIndex;
            }
            while (pos < text.length && /\s/.test(text[pos])) pos++;
            const parent = stack[stack.length - 1];
            parent.children.push(element);
            if (text.startsWith('/>', pos)) {
                pos += 2;
            } else if (text[pos] === '>') {
                pos += 1;
                stack.push(element);
            } else {
                throw error(`malformed start tag <${element.name}>`);
            }
        }
    }
    if (stack.length !== 1) {
        throw new XmlParseError(`XML parse error: unclosed element <${stack[stack.length - 1].name}>`);
    }
    const documentElement = root.children[0];
    if (!documentElement) {
        throw new XmlParseError('XML parse error: the document has no root element.');
    }
    finalize(documentElement);
    return documentElement;
}

function appendText(element, raw) {
    if (element.name === '#document') return;
    element.text += decodeEntities(raw);
    if (raw.trim() !== '') element._hasText = true;
}

function finalize(element) {
    if (!element._hasText && element.children.length > 0) {
        element.text = '';
    }
    delete element._hasText;
    for (const child of element.children) finalize(child);
}

/** Local part of a qualified name ("xs:element" -> "element"). */
function localName(name) {
    const index = name.indexOf(':');
    return index === -1 ? name : name.slice(index + 1);
}

function prefixOf(name) {
    const index = name.indexOf(':');
    return index === -1 ? '' : name.slice(0, index);
}

/** Attribute by local name, ignoring the prefix ("msdata:ReadOnly" ~ "ReadOnly"). */
function attr(element, name) {
    if (Object.prototype.hasOwnProperty.call(element.attributes, name)) return element.attributes[name];
    for (const [key, value] of Object.entries(element.attributes)) {
        if (localName(key) === name && !key.startsWith('xmlns')) return value;
    }
    return undefined;
}

function childrenByLocalName(element, name) {
    return element.children.filter(child => localName(child.name) === name);
}

function firstChild(element, name) {
    return element.children.find(child => localName(child.name) === name) || null;
}

/** Depth-first search for descendants with a local name. */
function descendants(element, name, output = []) {
    for (const child of element.children) {
        if (localName(child.name) === name) output.push(child);
        descendants(child, name, output);
    }
    return output;
}

/** Decodes XmlConvert-encoded names ("Order_x0020_Date" -> "Order Date"). */
function decodeName(name) {
    return localName(name).replace(/_x([0-9A-Fa-f]{4})_/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)));
}

module.exports = {
    XmlParseError,
    attr,
    childrenByLocalName,
    decodeEntities,
    decodeName,
    descendants,
    firstChild,
    localName,
    parse,
    prefixOf
};
