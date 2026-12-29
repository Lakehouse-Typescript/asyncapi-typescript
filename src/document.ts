import { Ajv, type ErrorObject, type ValidateFunction, type SchemaObject } from 'ajv'
import specs from '@asyncapi/specs'
import { parseDocument } from 'yaml'

export type JsonObject = Record<string, unknown>
export interface AsyncApiDocument extends JsonObject {
  asyncapi: '3.0.0' | '3.1.0'
  info: { title: string; version: string }
  channels?: Record<string, JsonObject>
  operations?: Record<string, JsonObject>
  components?: JsonObject
  defaultContentType?: string
}

export interface Diagnostic {
  readonly path: string
  readonly message: string
}

export class AsyncApiError extends Error {
  readonly diagnostics: readonly Diagnostic[]
  constructor(diagnostics: Diagnostic[]) {
    super(diagnostics.map((d) => (d.path || '/') + ' ' + d.message).join('\n'))
    this.name = 'AsyncApiError'
    this.diagnostics = diagnostics
  }
}
export function fail(path: string, message: string): never {
  throw new AsyncApiError([{ path, message }])
}
export function assert(condition: unknown, path: string, message: string): asserts condition {
  if (!condition) fail(path, message)
}
export function isObject(v: unknown): v is JsonObject {
  return !!v && typeof v === 'object' && !Array.isArray(v)
}
export function object(v: unknown, path: string): JsonObject {
  assert(isObject(v), path, 'Expected an object')
  return v
}
export function escapePart(key: string) {
  return key.replaceAll('~', '~0').replaceAll('/', '~1')
}
export function pointerParts(ref: unknown, path: string): string[] {
  assert(
    typeof ref === 'string' && ref.startsWith('#/'),
    path,
    'Expected a local JSON Pointer reference',
  )
  let decoded: string
  try {
    decoded = decodeURIComponent(ref.slice(2))
  } catch {
    return fail(path, 'Invalid percent encoding in reference')
  }
  return decoded.split('/').map((token) => {
    assert(!/~(?![01])/.test(token), path, 'Invalid JSON Pointer escape')
    return token.replaceAll('~1', '/').replaceAll('~0', '~')
  })
}
export function lookup(root: unknown, parts: readonly string[]): unknown {
  let node: unknown = root
  for (const k of parts) {
    if (node === null || typeof node !== 'object' || !Object.hasOwn(node, k)) return undefined
    node = (node as JsonObject)[k]
  }
  return node
}

export function resolve(doc: AsyncApiDocument, input: unknown, path: string, kind?: string): JsonObject {
  let value = object(input, path)
  const visited = new Set<object>()
  while (Object.hasOwn(value, '$ref')) {
    assert(!visited.has(value), path, 'Circular reference at ' + String(value.$ref))
    visited.add(value)
    const parts = pointerParts(value.$ref, path)
    if (kind) assert(parts.at(-2) === kind, path, 'Expected a ' + kind + ' reference')
    const next = lookup(doc, parts)
    assert(next !== undefined, path, 'Unresolved reference ' + String(value.$ref))
    value = object(next, path)
  }
  return value
}

const cache = new Map<string, ValidateFunction>()
function validator(version: AsyncApiDocument['asyncapi']) {
  const cached = cache.get(version)
  if (cached) return cached
  const ajv = new Ajv({ strict: false, inlineRefs: false, validateFormats: false, ownProperties: true })
  const v = ajv.compile(specs.schemasWithoutId[version] as SchemaObject)
  cache.set(version, v)
  return v
}
export function errors(path: string, items?: null | ErrorObject[]): Diagnostic[] {
  return (items ?? []).map((e) => ({ path: path + e.instancePath, message: e.message ?? e.keyword }))
}
export function parseAsyncApi(input: unknown): AsyncApiDocument {
  let data = input
  if (typeof data === 'string') {
    const source = parseDocument(data, { prettyErrors: false, stringKeys: true })
    const issues = [...source.errors, ...source.warnings]
    if (issues.length)
      throw new AsyncApiError(
        issues.map((e) => ({ path: '', message: e.message + ' at offset ' + e.pos[0] })),
      )
    try {
      data = source.toJS({ maxAliasCount: 100 })
    } catch (e) {
      return fail('', String(e))
    }
  }
  const doc = object(data, '')
  assert(
    doc.asyncapi === '3.0.0' || doc.asyncapi === '3.1.0',
    '/asyncapi',
    'Expected AsyncAPI 3.0.0 or 3.1.0',
  )
  let safe: JsonObject
  try {
    // Accept the same tree through YAML and the object API. Copy it so later mutations stay local.
    safe = JSON.parse(
      JSON.stringify(doc, (_, v) => {
        if (
          typeof v === 'bigint' ||
          typeof v === 'function' ||
          typeof v === 'symbol' ||
          v === undefined ||
          (typeof v === 'number' && !Number.isFinite(v))
        )
          fail('', 'Expected JSON-compatible document values')
        return v
      }),
    )
  } catch (error) {
    return fail('', error instanceof Error ? error.message : String(error))
  }
  const validate = validator(doc.asyncapi)
  if (!validate(safe)) throw new AsyncApiError(errors('', validate.errors))
  return safe as AsyncApiDocument
}
