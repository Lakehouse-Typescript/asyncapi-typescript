import { Ajv, type ValidateFunction } from 'ajv'
import { fullFormats } from 'ajv-formats/dist/formats.js'
import {
  assert,
  fail,
  isObject,
  lookup,
  object,
  pointerParts,
  type AsyncApiDocument,
  type JsonObject,
} from './document.js'

export type Schema = JsonObject | boolean

export function unwrap(schema: unknown, path: string): Schema {
  if (schema === undefined) return true
  if (typeof schema === 'boolean') return schema
  const node = object(schema, path)
  if (!Object.hasOwn(node, 'schema') && !Object.hasOwn(node, 'schemaFormat')) return node
  const format = String(
    node.schemaFormat ?? 'application/vnd.aai.asyncapi+json;version=3.0.0',
  ).replaceAll(' ', '')
  assert(
    /^application\/(?:vnd\.aai\.asyncapi(?:\+json|\+yaml)?;version=3\.[01]\.0|schema\+(?:json|yaml);version=draft-07)$/.test(
      format,
    ),
    path + '/schemaFormat',
    'Unsupported schema format ' + format,
  )
  return typeof node.schema === 'boolean' ? node.schema : object(node.schema, path + '/schema')
}

export function schemaValidator(doc: AsyncApiDocument) {
  const ajv = new Ajv({
    strict: false,
    strictNumbers: true,
    inlineRefs: false,
    ownProperties: true,
    formats: fullFormats,
    addUsedSchema: false,
  })
  const schemas = Object.fromEntries(
    Object.entries((doc.components?.schemas ?? {}) as JsonObject).map(([k, v]) => [k, v]),
  )
  const validators = new Map<Schema, ValidateFunction>()
  // Resolve only the components used by this message. References may recurse through properties.
  function componentsFor(schema: Schema, path: string) {
    const selected = new Map<string, Schema>()
    const active = new Map<JsonObject, number>()
    const complete = new Set<JsonObject>()
    function visit(node: unknown, depth: number) {
      if (!isObject(node) || complete.has(node)) return
      const previous = active.get(node)
      if (previous !== undefined) {
        assert(previous < depth, path, 'Circular schema requires recursion through a property or item')
        return
      }
      active.set(node, depth)
      if (typeof node.$ref === 'string') {
        const parts = pointerParts(node.$ref, path)
        const [base, kind, key, ...tail] = parts
        let target: unknown
        if (base === 'definitions') target = lookup(schema, parts)
        else if (
          base === 'components' &&
          kind === 'schemas' &&
          key !== undefined &&
          Object.hasOwn(schemas, key)
        ) {
          if (!selected.has(key)) selected.set(key, unwrap(schemas[key], path))
          target = lookup(selected.get(key), tail)
        }
        assert(target !== undefined, path, 'Unresolved schema reference ' + node.$ref)
        visit(target, depth)
      }
      for (const k of [
        'allOf',
        'oneOf',
        'anyOf',
        'items',
        'additionalItems',
        'contains',
        'not',
        'if',
        'then',
        'else',
        'propertyNames',
        'additionalProperties',
      ]) {
        const part = node[k]
        const childDepth = [
          'items',
          'additionalItems',
          'contains',
          'propertyNames',
          'additionalProperties',
        ].includes(k)
          ? depth + 1
          : depth
        if (Array.isArray(part)) part.forEach((v) => visit(v, childDepth))
        else visit(part, childDepth)
      }
      for (const k of ['properties', 'patternProperties', 'dependencies']) {
        const part = node[k]
        if (isObject(part))
          Object.values(part).forEach((v) => visit(v, k === 'dependencies' ? depth : depth + 1))
      }
      active.delete(node)
      complete.add(node)
    }
    visit(schema, 0)
    return { schemas: Object.fromEntries(selected) }
  }
  return (input: Schema, path: string) => {
    const cached = validators.get(input)
    if (cached) return cached
    const components = componentsFor(input, path)
    try {
      // Local component references work in nested arrays, objects and recursive payloads.
      const definitions = isObject(input) && isObject(input.definitions) ? input.definitions : {}
      const validate = ajv.compile({ components, definitions, allOf: [input] })
      validators.set(input, validate)
      return validate
    } catch (e) {
      return fail(path, e instanceof Error ? e.message : String(e))
    }
  }
}
