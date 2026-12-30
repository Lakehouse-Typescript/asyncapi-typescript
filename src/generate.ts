import {
  isObject,
  parseAsyncApi,
  pointerParts,
  type AsyncApiDocument,
  type JsonObject,
} from './document.js'
import { plans, unwrap, type MessagePlan, type OperationPlan, type Schema } from './runtime.js'

const q = (value: unknown) => JSON.stringify(value)
const join = (types: string[], symbol = ' | ') =>
  types.length ? '(' + types.join(symbol) + ')' : 'never'

function typeEmitter(doc: AsyncApiDocument) {
  const aliases = new Map<string, string>()
  const schemas = (doc.components?.schemas ?? {}) as JsonObject
  function print(schema: Schema): string {
    if (typeof schema === 'boolean') return schema ? 'unknown' : 'never'
    if (typeof schema.$ref === 'string') {
      const [base, group, name, ...extra] = pointerParts(schema.$ref, '/$ref')
      if (base !== 'components' || group !== 'schemas' || !name || extra.length) return 'unknown'
      if (!aliases.has(name)) {
        aliases.set(name, 'unknown')
        aliases.set(name, print(unwrap(schemas[name], schema.$ref)))
      }
      return 'Schemas[' + q(name) + ']'
    }
    if (Object.hasOwn(schema, 'const')) return q(schema.const)
    if (Array.isArray(schema.enum)) return join(schema.enum.map(q))
    if (Array.isArray(schema.type)) return join(schema.type.map((type) => print({ ...schema, type })))
    const composition = ['allOf', 'anyOf', 'oneOf'].find((k) => Array.isArray(schema[k]))
    if (composition) {
      const parts = (schema[composition] as unknown[]).map((x) => print(unwrap(x, '/' + composition)))
      const base = { ...schema }
      delete base[composition]
      const inner = join(parts, composition === 'allOf' ? ' & ' : ' | ')
      const outer = print(base)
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
          const entries = schema.items.map((s) => print(unwrap(s, '/items')))
          const n = Number(schema.minItems ?? 0)
          if (schema.additionalItems !== false)
            entries.push('...Array<' + print(unwrap(schema.additionalItems, '/additionalItems')) + '>')
          return (
            '[' +
            entries.map((s, i) => (i >= n && !s.startsWith('...') ? '(' + s + ')?' : s)).join(', ') +
            ']'
          )
        }
        return 'Array<' + print(unwrap(schema.items, '/items')) + '>'
      }
      default: {
        if (schema.type !== 'object' && !isObject(schema.properties) && !Array.isArray(schema.required))
          return 'unknown'
        const required = new Set((schema.required ?? []) as string[])
        const properties = (schema.properties ?? {}) as JsonObject
        const fields = Object.entries(properties).map(
          ([name, value]) =>
            q(name) + (required.has(name) ? '' : '?') + ': ' + print(unwrap(value, '/properties')),
        )
        for (const name of required)
          if (!Object.hasOwn(properties, name)) fields.push(q(name) + ': unknown')
        if (schema.additionalProperties !== false) {
          fields.push(
            '[key: string]: ' +
              (fields.length
                ? 'unknown'
                : print(unwrap(schema.additionalProperties, '/additionalProperties'))),
          )
        }
        return fields.length ? '{ ' + fields.join('; ') + ' }' : 'Record<string, never>'
      }
    }
  }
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
    const headers = m.headers === true ? 'Readonly<Record<string, unknown>>' : print(m.headers)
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
      print(m.payload) +
      '; ' +
      (!send && m.contentType ? 'contentType: ' + q(m.contentType) + '; ' : '') +
      '}'
    )
  }
  return { aliases, variant }
}

/** Produce an ESM TypeScript module with operations, message types and runtime validation. */
export function generateClient(input: unknown): string {
  const doc = parseAsyncApi(input)
  const compiled = plans(doc)
  const { aliases, variant } = typeEmitter(doc)
  const send: string[] = [],
    receive: string[] = []
  for (const plan of compiled.values()) {
    const members = plan.accepted.map((item) => variant(plan, item, plan.action === 'send'))
    const target = plan.action === 'send' ? send : receive
    target.push('  ' + q(plan.id) + ': ' + join(members))
  }
  const body = [
    '// Generated from an AsyncAPI contract. Regenerate this module after changing the contract.',
    'import { compileAsyncApi, type BoundAsyncApi, type MessageCodec' +
      (receive.length ? ', type Inbound' : '') +
      (send.length ? ', type Message' : '') +
      ' } from "asyncapi-typescript"',
    '',
    'export interface Schemas {',
    ...Array.from(aliases, ([key, type]) => '  ' + q(key) + ': ' + type),
    '}',
    'export interface Sends {',
    ...send,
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
      'export function send<K extends keyof Sends>(id: K, input: Sends[K]): Message {',
      '  return api.send(id, input)',
      '}',
      'export function publish<K extends keyof Sends, R>(id: K, input: Sends[K], deliver: (message: Message) => R | PromiseLike<R>): Promise<R> {',
      '  return api.publish(id, input, deliver)',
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
