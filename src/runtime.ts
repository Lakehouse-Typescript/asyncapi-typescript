import { Ajv, type ValidateFunction } from 'ajv'
import { fullFormats } from 'ajv-formats/dist/formats.js'
import { compileAddress, type Address, type Parameters } from './address.js'
import {
  AsyncApiError,
  assert,
  errors,
  escapePart,
  fail,
  isObject,
  lookup,
  object,
  parseAsyncApi,
  pointerParts,
  resolve,
  type AsyncApiDocument,
  type Diagnostic,
  type JsonObject,
} from './document.js'

export interface Outbound {
  payload: unknown
  headers?: Readonly<JsonObject>
  parameters?: Parameters
  address?: string
  messageId?: string
}
export interface Inbound {
  address: string
  payload: unknown
  headers?: Readonly<JsonObject>
  messageId?: string
  contentType?: string
}
export interface Message extends Inbound {
  headers: Readonly<JsonObject>
  parameters: Parameters
  messageId: string
  correlationId?: unknown
}
export interface Operation {
  readonly id: string
  readonly action: 'send' | 'receive'
  readonly channelId: string
  readonly address: string | null
  readonly messages: readonly string[]
}
/** Map between contract messages and a transport's producer and consumer records. */
export interface MessageCodec<Encoded, Received = Encoded> {
  encode(message: Message): Encoded
  decode(record: Received): Inbound
}

export interface BoundAsyncApi<
  Encoded,
  Received,
  Sends = Record<string, Outbound>,
  Receives = Record<string, Message>,
> {
  send<K extends keyof Sends & string>(operationId: K, input: Sends[K]): Encoded
  receive<K extends keyof Receives & string>(operationId: K, record: Received): Receives[K]
  publish<R, K extends keyof Sends & string = keyof Sends & string>(
    operationId: K,
    input: Sends[K],
    deliver: (record: Encoded) => R | PromiseLike<R>,
  ): Promise<R>
  consume<K extends keyof Receives & string>(
    operationId: K,
    stream: Iterable<Received> | AsyncIterable<Received>,
    handle: (message: Receives[K]) => unknown,
  ): Promise<number>
}

export interface AsyncApi extends BoundAsyncApi<Message, Inbound> {
  readonly document: AsyncApiDocument
  readonly operations: readonly Operation[]
  bind<Encoded, Received>(codec: MessageCodec<Encoded, Received>): BoundAsyncApi<Encoded, Received>
}

export type Schema = JsonObject | boolean
export interface MessagePlan {
  id: string
  contentType?: string
  payload: Schema
  headers: Schema
  validatePayload: ValidateFunction
  validateHeaders: ValidateFunction
  correlation?: { from: 'headers' | 'payload'; parts: string[] }
}
export interface OperationPlan extends Operation {
  target: Address
  accepted: readonly MessagePlan[]
  available: readonly MessagePlan[]
}
function mergeDefaults(target: JsonObject, defaults: JsonObject) {
  const merged = new Map(Object.entries(target))
  for (const [k, v] of Object.entries(defaults)) {
    const old = merged.get(k)
    if (isObject(old) && isObject(v)) merged.set(k, mergeDefaults(old, v))
    else if (!merged.has(k) && v !== null) merged.set(k, v)
  }
  return Object.fromEntries(merged)
}
function traits(doc: AsyncApiDocument, input: unknown, path: string, kind: 'messages' | 'operations') {
  let node = resolve(doc, input, path, kind)
  if (Array.isArray(node.traits)) {
    for (const [i, ref] of node.traits.entries())
      node = mergeDefaults(
        node,
        resolve(
          doc,
          ref,
          path + '/traits/' + i,
          kind === 'messages' ? 'messageTraits' : 'operationTraits',
        ),
      )
  }
  return node
}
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

function schemaValidator(doc: AsyncApiDocument) {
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

function readCorrelation(doc: AsyncApiDocument, input: unknown, path: string) {
  const { location } = resolve(doc, input, path, 'correlationIds')
  const match = typeof location === 'string' && /^\$message\.(header|payload)(#.*)$/.exec(location)
  assert(match, path, 'Expected a message header or payload expression')
  return {
    from: match[1] === 'header' ? ('headers' as const) : ('payload' as const),
    parts: match[2] === '#' ? [] : pointerParts(match[2], path),
  }
}
function channelPlans(doc: AsyncApiDocument) {
  const validator = schemaValidator(doc)
  const channels = new Map<string, { target: Address; available: MessagePlan[] }>()
  for (const [id, input] of Object.entries(doc.channels ?? {})) {
    const path = '/channels/' + escapePart(id)
    const channel = resolve(doc, input, path, 'channels')
    const target = compileAddress(doc, channel, path)
    const available: MessagePlan[] = []
    for (const [name, ref] of Object.entries((channel.messages ?? {}) as JsonObject)) {
      const at = path + '/messages/' + escapePart(name)
      const message = traits(doc, ref, at, 'messages')
      const payload = unwrap(message.payload, at + '/payload')
      const headers = unwrap(message.headers, at + '/headers')
      if (isObject(headers)) {
        const resolved = resolve(doc, headers, at + '/headers')
        const shape = unwrap(resolved, at + '/headers')
        assert(
          isObject(shape) && (!shape.type || shape.type === 'object'),
          at + '/headers',
          'Message headers require an object schema',
        )
      }
      const contentType = message.contentType ?? doc.defaultContentType
      const correlation =
        message.correlationId === undefined
          ? undefined
          : readCorrelation(doc, message.correlationId, at + '/correlationId')
      available.push({
        id: name,
        payload,
        headers,
        validatePayload: validator(payload, at + '/payload'),
        validateHeaders: validator(headers, at + '/headers'),
        ...(typeof contentType === 'string' && { contentType }),
        ...(correlation && { correlation }),
      })
    }
    channels.set(id, { target, available })
  }
  return channels
}

export function plans(doc: AsyncApiDocument) {
  const channels = channelPlans(doc)
  const ops = new Map<string, OperationPlan>()
  for (const [id, ref] of Object.entries(doc.operations ?? {})) {
    const at = '/operations/' + escapePart(id)
    const op = traits(doc, ref, at, 'operations')
    assert(op.action === 'send' || op.action === 'receive', at + '/action', 'Expected send or receive')
    const parts = pointerParts(object(op.channel, at + '/channel').$ref, at + '/channel')
    const channelId = parts[1]!
    const target = channels.get(channelId)
    assert(
      parts.length === 2 && parts[0] === 'channels' && target,
      at + '/channel',
      'Reference a root channel',
    )
    const accepted = Array.isArray(op.messages)
      ? op.messages.map((item, i) => {
          const path = at + '/messages/' + i
          const ref = pointerParts(object(item, path).$ref, path)
          const message = target.available.find((m) => m.id === ref[3])
          assert(
            ref.length === 4 &&
              ref[0] === 'channels' &&
              ref[1] === channelId &&
              ref[2] === 'messages' &&
              message,
            path,
            'Reference a message in the selected channel',
          )
          return message
        })
      : target.available
    assert(accepted.length > 0, at + '/messages', 'Select at least one channel message for execution')
    assert(new Set(accepted).size === accepted.length, at + '/messages', 'Choose each message once')
    ops.set(id, {
      id,
      action: op.action,
      channelId,
      address: target.target.template,
      messages: accepted.map((m) => m.id),
      accepted,
      ...target,
    })
  }
  return ops
}

function match(
  plan: OperationPlan,
  input: Outbound | Inbound,
  address: string,
  parameters: Parameters,
): Message {
  assert(isObject(input) && Object.hasOwn(input, 'payload'), '/payload', 'Supply a message payload')
  const headers = input.headers === undefined ? {} : object(input.headers, '/headers')
  const matches: MessagePlan[] = []
  const failures: Diagnostic[] = []
  for (const item of plan.available) {
    const path = '/channels/' + escapePart(plan.channelId) + '/messages/' + escapePart(item.id)
    if (!item.validatePayload(input.payload))
      failures.push(...errors(path + '/payload', item.validatePayload.errors))
    else if (!item.validateHeaders(headers))
      failures.push(...errors(path + '/headers', item.validateHeaders.errors))
    else matches.push(item)
  }
  if (!matches.length) throw new AsyncApiError(failures)
  const selected = matches[0]!
  assert(
    matches.length === 1,
    '/messageId',
    'Ambiguous channel messages ' + matches.map((m) => m.id).join(', '),
  )
  assert(plan.accepted.includes(selected), '/messageId', 'Message is outside this operation')
  assert(
    input.messageId === undefined || input.messageId === selected.id,
    '/messageId',
    'Message ID conflicts with the validated schema',
  )
  if ('contentType' in input && input.contentType !== undefined && selected.contentType !== undefined) {
    const mime = (s: string) => s.split(';', 1)[0]!.trim().toLowerCase()
    assert(
      typeof input.contentType === 'string' && mime(input.contentType) === mime(selected.contentType),
      '/contentType',
      'Unexpected content type',
    )
  }
  const message: Message = {
    address,
    parameters,
    messageId: selected.id,
    headers,
    payload: input.payload,
    ...(selected.contentType !== undefined && { contentType: selected.contentType }),
  }
  if (selected.correlation) {
    const { from, parts } = selected.correlation
    const correlationId = lookup(message[from], parts)
    if (correlationId !== undefined) message.correlationId = correlationId
  }
  return message
}

export function compileAsyncApi(input: unknown): AsyncApi {
  const document = parseAsyncApi(input)
  const compiled = plans(document)
  const operations = Array.from(compiled.values(), ({ id, action, channelId, address, messages }) => ({
    id,
    action,
    channelId,
    address,
    messages,
  }))
  function get(id: string, action: 'send' | 'receive') {
    const plan = compiled.get(id)
    assert(plan, '/operations', 'Unknown operation ' + id)
    assert(
      plan.action === action,
      '/operations/' + escapePart(id),
      'Expected a ' + action + ' operation',
    )
    return plan
  }
  function send(id: string, input: Outbound) {
    const plan = get(id, 'send')
    assert(isObject(input), '/', 'Expected a message object')
    if (input.parameters !== undefined) object(input.parameters, '/parameters')
    const { address, parameters } = plan.target.render(input.parameters ?? {}, input.address)
    return match(plan, input, address, parameters)
  }
  function receive(plan: OperationPlan, input: Inbound) {
    assert(isObject(input), '/', 'Expected a message object')
    return match(plan, input, input.address, plan.target.match(input.address))
  }
  function bind<Encoded, Received>(
    codec: MessageCodec<Encoded, Received>,
  ): BoundAsyncApi<Encoded, Received> {
    function encode(id: string, input: Outbound) {
      return codec.encode(send(id, input))
    }
    return {
      send: encode,
      receive(id, record) {
        return receive(get(id, 'receive'), codec.decode(record))
      },
      async publish(id, input, deliver) {
        return await deliver(encode(id, input))
      },
      async consume(id, stream, handle) {
        const plan = get(id, 'receive')
        let count = 0
        for await (const record of stream) {
          await handle(receive(plan, codec.decode(record)))
          count++
        }
        return count
      },
    }
  }
  const messages = bind<Message, Inbound>({ encode: (message) => message, decode: (message) => message })
  return { document, operations, bind, ...messages }
}

export function validateAsyncApi(input: unknown): readonly Diagnostic[] {
  try {
    compileAsyncApi(input)
    return []
  } catch (e) {
    if (e instanceof AsyncApiError) return e.diagnostics
    throw e
  }
}
