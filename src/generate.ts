import {
  isObject,
  lookup,
  parseAsyncApi,
  pointerParts,
  type AsyncApiDocument,
  type JsonObject,
} from './document.js'
import { plans, unwrap, type MessagePlan, type OperationPlan, type Schema } from './runtime.js'

const q = (value: unknown) => JSON.stringify(value)
const join = (types: string[], symbol = ' | ') =>
  types.length ? '(' + types.join(symbol) + ')' : 'never'

function pointerTypes(print: (schema: Schema, root?: JsonObject) => string) {
  const references: string[] = []
  const scopes = new Map<JsonObject | undefined, Map<JsonObject, string>>()
  let nextId = 0

  function pointerType(target: unknown, root?: JsonObject): string {
    if (typeof target === 'boolean') {
      return print(target)
    }
    if (!isObject(target)) {
      return 'unknown'
    }

    // Headers and payloads may resolve the same pointer against different definitions.
    let names = scopes.get(root)
    if (!names) {
      names = new Map()
      scopes.set(root, names)
    }
    const cached = names.get(target)
    if (cached) {
      return cached
    }

    // Reserve the name before descending so recursive references terminate.
    const name = 'Ref' + nextId++
    names.set(target, name)
    references.push('type ' + name + ' = ' + print(target, root))
    return name
  }

  return { references, pointerType }
}

function schemaPrinter(doc: AsyncApiDocument) {
  const aliases = new Map<string, Set<string>>()
  const { references, pointerType } = pointerTypes(print)
  const schemas = (doc.components?.schemas ?? {}) as JsonObject

  function reference(ref: string, root?: JsonObject): string {
    const parts = pointerParts(ref, '/$ref')
    const [base, group, name, ...tail] = parts
    if (base === 'definitions') {
      return pointerType(lookup(root, parts), root)
    }
    if (base !== 'components' || group !== 'schemas' || name === undefined) {
      return 'unknown'
    }
    const component = unwrap(schemas[name], ref)
    if (tail.length) {
      return pointerType(lookup(component, tail), root)
    }
    let variants = aliases.get(name)
    if (!variants) {
      variants = new Set()
      aliases.set(name, variants)
      if (!root) {
        variants.add(print(component))
      }
    }
    // A component may use local definitions. Keep each operation's exact type
    // and expose all observed variants under the public component name.
    if (root) {
      const type = pointerType(component, root)
      variants.add(type)
      return type
    }
    return 'Schemas[' + q(name) + ']'
  }

  function print(schema: Schema, root?: JsonObject): string {
    if (typeof schema === 'boolean') return schema ? 'unknown' : 'never'
    if (typeof schema.$ref === 'string') {
      return reference(schema.$ref, root)
    }
    const nested = (value: unknown, path: string) => print(unwrap(value, path), root)
    if (Object.hasOwn(schema, 'const')) return q(schema.const)
    if (Array.isArray(schema.enum)) return join(schema.enum.map(q))
    if (Array.isArray(schema.type)) {
      return join(schema.type.map((type) => print({ ...schema, type }, root)))
    }
    const composition = ['allOf', 'anyOf', 'oneOf'].find((k) => Array.isArray(schema[k]))
    if (composition) {
      const parts = (schema[composition] as unknown[]).map((x) => nested(x, '/' + composition))
      const base = { ...schema }
      delete base[composition]
      const inner = join(parts, composition === 'allOf' ? ' & ' : ' | ')
      const outer = print(base, root)
      return outer === 'unknown' ? inner : '(' + outer + ' & ' + inner + ')'
    }
    switch (schema.type) {
      case 'string':
        return 'string'
      case 'boolean':
        return 'boolean'
      case 'number':
      case 'integer':
        return 'number'
      case 'null':
        return 'null'
      case 'array': {
        if (Array.isArray(schema.items)) {
          const entries = schema.items.map((s) => nested(s, '/items'))
          const n = Number(schema.minItems ?? 0)
          if (schema.additionalItems !== false)
            entries.push('...Array<' + nested(schema.additionalItems, '/additionalItems') + '>')
          return (
            '[' +
            entries.map((s, i) => (i >= n && !s.startsWith('...') ? '(' + s + ')?' : s)).join(', ') +
            ']'
          )
        }
        return 'Array<' + nested(schema.items, '/items') + '>'
      }
      default: {
        if (schema.type !== 'object' && !isObject(schema.properties) && !Array.isArray(schema.required))
          return 'unknown'
        const required = new Set((schema.required ?? []) as string[])
        const properties = (schema.properties ?? {}) as JsonObject
        const fields = Object.entries(properties).map(
          ([name, value]) =>
            q(name) + (required.has(name) ? '' : '?') + ': ' + nested(value, '/properties'),
        )
        for (const name of required)
          if (!Object.hasOwn(properties, name)) fields.push(q(name) + ': unknown')
        if (schema.additionalProperties !== false) {
          fields.push(
            '[key: string]: ' +
              (fields.length
                ? 'unknown'
                : nested(schema.additionalProperties, '/additionalProperties')),
          )
        }
        return fields.length ? '{ ' + fields.join('; ') + ' }' : 'Record<string, never>'
      }
    }
  }
  function printRoot(schema: Schema) {
    return print(schema, isObject(schema) && isObject(schema.definitions) ? schema : undefined)
  }
  return { printRoot, aliases, references }
}

function typeEmitter(doc: AsyncApiDocument) {
  const { printRoot, aliases, references } = schemaPrinter(doc)
  function parameters(plan: OperationPlan, send: boolean) {
    const params = plan.target.parameters
    if (!params.length) return send ? '' : 'parameters: Record<string, never>; '
    const fields = params.map(
      (p) =>
        q(p.name) +
        (send && p.defaultValue !== undefined ? '?' : '') +
        ': ' +
        (p.choices ? join(p.choices.map(q)) : 'string'),
    )
    return (
      'parameters' +
      (send && params.every((p) => p.defaultValue !== undefined) ? '?' : '') +
      ': { ' +
      fields.join('; ') +
      ' }; '
    )
  }
  function variant(plan: OperationPlan, m: MessagePlan, send: boolean) {
    const headers = m.headers === true ? 'Readonly<Record<string, unknown>>' : printRoot(m.headers)
    const required = m.headers !== true && !m.validateHeaders({})
    const address = send
      ? plan.address === null
        ? 'address: string; '
        : ''
      : 'address: string; correlationId?: unknown; '
    return (
      '{ ' +
      address +
      parameters(plan, send) +
      'messageId' +
      (send ? '?' : '') +
      ': ' +
      q(m.id) +
      '; headers' +
      (send && !required ? '?' : '') +
      ': ' +
      headers +
      '; payload: ' +
      printRoot(m.payload) +
      '; ' +
      (!send && m.contentType ? 'contentType: ' + q(m.contentType) + '; ' : '') +
      '}'
    )
  }
  return { aliases, references, variant }
}

/** Produce an ESM TypeScript module with operations, message types and runtime validation. */
export function generateClient(input: unknown): string {
  const doc = parseAsyncApi(input)
  const compiled = plans(doc)
  const { aliases, references, variant } = typeEmitter(doc)
  const send: string[] = [],
    sent: string[] = [],
    receive: string[] = []
  for (const plan of compiled.values()) {
    const members = plan.accepted.map((item) => variant(plan, item, plan.action === 'send'))
    const target = plan.action === 'send' ? send : receive
    target.push('  ' + q(plan.id) + ': ' + join(members))
    if (plan.action === 'send') {
      const messages = plan.accepted.map((item) => variant(plan, item, false))
      sent.push('  ' + q(plan.id) + ': Message & ' + join(messages))
    }
  }
  const body = [
    '// Generated from an AsyncAPI contract. Regenerate this module after changing the contract.',
    'import { compileAsyncApi, type BoundAsyncApi, type MessageCodec' +
      (receive.length ? ', type Inbound' : '') +
      (send.length ? ', type Message' : '') +
      ' } from "asyncapi-typescript"',
    '',
    ...references,
    'export interface Schemas {',
    ...Array.from(aliases, ([key, types]) => '  ' + q(key) + ': ' + [...types].join(' | ')),
    '}',
    'export interface Sends {',
    ...send,
    '}',
    'export interface Sent {',
    ...sent,
    '}',
    'export interface Receives {',
    ...receive,
    '}',
    '',
    'export const api = compileAsyncApi(JSON.parse(' + q(q(doc)) + '))',
    '',
    'export function bind<Encoded, Received>(codec: MessageCodec<Encoded, Received>): BoundAsyncApi<Encoded, Received, Sends, Receives> {',
    '  return api.bind(codec) as unknown as BoundAsyncApi<Encoded, Received, Sends, Receives>',
    '}',
  ]
  if (send.length)
    body.push(
      '',
      'export function send<K extends keyof Sends>(id: K, input: Sends[K]): Sent[K] {',
      '  return api.send(id, input) as Sent[K]',
      '}',
      'export function publish<K extends keyof Sends, R>(id: K, input: Sends[K], deliver: (message: Sent[K]) => R | PromiseLike<R>): Promise<R> {',
      '  return api.publish(id, input, message => deliver(message as Sent[K]))',
      '}',
    )
  if (receive.length)
    body.push(
      '',
      'export function receive<K extends keyof Receives>(id: K, message: Inbound): Receives[K] {',
      '  return api.receive(id, message) as unknown as Receives[K]',
      '}',
      'export function consume<K extends keyof Receives>(id: K, messages: Iterable<Inbound> | AsyncIterable<Inbound>, handle: (message: Receives[K]) => unknown): Promise<number> {',
      '  return api.consume(id, messages, message => handle(message as unknown as Receives[K]))',
      '}',
    )
  return body.join('\n') + '\n'
}
