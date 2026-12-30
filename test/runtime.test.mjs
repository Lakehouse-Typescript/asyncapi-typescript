import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { Parser } from '@asyncapi/parser'
import { parseAsyncApi, compileAsyncApi, validateAsyncApi, AsyncApiError } from 'asyncapi-typescript'
const source = readFileSync(new URL('../examples/orders.yaml', import.meta.url), 'utf8')
const base = parseAsyncApi(source)
const edit = (fn) => {
  const doc = structuredClone(base)
  fn(doc)
  return doc
}
const input = {
  parameters: { region: 'eu' },
  payload: {
    id: 'id1',
    type: 'com.example.order.created',
    source: '/shop',
    specversion: '1.0',
    data: { orderId: '9007199254740993', totalCents: 510 },
  },
}
const api = compileAsyncApi(base)

test('the official AsyncAPI parser agrees on both supported versions, channels and operations', async () => {
  for (const version of ['3.0.0', '3.1.0']) {
    const doc = edit((d) => (d.asyncapi = version))
    const { document, diagnostics } = await new Parser().parse(JSON.stringify(doc))
    assert.deepEqual(
      diagnostics.filter((d) => d.severity === 0),
      [],
    )
    assert.ok(document)
    const ours = compileAsyncApi(doc)
    assert.deepEqual(
      ours.operations.map((o) => o.id),
      document
        .operations()
        .all()
        .map((o) => o.id()),
    )
    for (const op of ours.operations) {
      const reference = document.operations().get(op.id)
      assert.equal(reference.action(), op.action)
      assert.equal(reference.channels().all()[0].address(), op.address)
    }
  }
})
test('compiled operations preserve identity, recover address parameters and separate application headers', () => {
  const outgoing = api.send('publishOrder', input)
  assert.equal(outgoing.correlationId, 'id1')
  assert.equal(outgoing.address, 'orders.eu.created')
  assert.equal(outgoing.messageId, 'OrderCreated')
  assert.equal(outgoing.contentType, 'application/cloudevents+json')
  assert.deepEqual(api.receive('readOrder', outgoing), outgoing)
  assert.deepEqual(api.receive('readOrder', { ...outgoing, address: 'orders.us.created' }).parameters, {
    region: 'us',
  })
  assert.throws(() => api.receive('publishOrder', outgoing), /receive operation/)
  assert.throws(() => api.send('readOrder', input), /send operation/)
  assert.throws(
    () => api.receive('readOrder', { ...outgoing, address: 'orders.ca.created' }),
    /parameter/,
  )
  assert.throws(
    () => api.receive('readOrder', { ...outgoing, address: 'orders-us-created' }),
    /different channel/,
  )
  assert.throws(
    () => api.receive('readOrder', { ...outgoing, contentType: 'text/plain' }),
    /content type/,
  )
  assert.throws(() => api.receive('readOrder', { ...outgoing, messageId: 'other' }), /ID conflicts/)
  assert.throws(() => api.send('other', input), /Unknown operation/)
  assert.throws(
    () => api.send('publishOrder', { ...input, parameters: { region: 'us', extra: 'x' } }),
    /Unknown parameter/,
  )
})
test('validation covers nested JSON Schema and runs before publication', async () => {
  let sent = 0
  for (const bad of [
    { orderId: 14, totalCents: 1 },
    { orderId: 'x', totalCents: 1 },
    { orderId: '3', totalCents: 1.5 },
    { orderId: '4', totalCents: -1 },
    { orderId: '5', totalCents: 0, extra: false },
    {},
  ]) {
    await assert.rejects(
      api.publish('publishOrder', { ...input, payload: { ...input.payload, data: bad } }, () => sent++),
      (e) => {
        assert(e instanceof AsyncApiError)
        return e.diagnostics.some((d) =>
          d.path.startsWith('/channels/orders/messages/OrderCreated/payload/data'),
        )
      },
    )
  }
  assert.equal(sent, 0)
  assert.equal(await api.publish('publishOrder', input, async () => ++sent), 1)
})
test('consumer awaits downstream work in order and closes the source on rejection', async () => {
  const done = []
  async function* stream() {
    try {
      for (let i = 0; i < 5; ++i)
        yield api.send('publishOrder', { ...input, payload: { ...input.payload, id: String(i) } })
    } finally {
      done.push('closed')
    }
  }
  await assert.rejects(
    api.consume('readOrder', stream(), async (message) => {
      await new Promise((r) => setImmediate(r))
      if (message.payload.id === '2') throw new Error('storage stopped')
      done.push(message.correlationId)
    }),
    /storage stopped/,
  )
  assert.deepEqual(done, ['0', '1', 'closed'])
  assert.equal(await api.consume('readOrder', stream(), () => {}), 5)
})
test('message traits provide strict headers and escaped correlation pointers', () => {
  const model = edit((d) => {
    d.components.messageTraits = {
      Trace: {
        headers: {
          type: 'object',
          required: ['trace/id'],
          properties: { 'trace/id': { type: 'string', format: 'uuid' } },
        },
        contentType: 'text/plain',
      },
    }
    const m = d.components.messages.OrderCreated
    m.traits = [{ $ref: '#/components/messageTraits/Trace' }]
    m.correlationId.location = '$message.header#/trace~1id'
  })
  const events = compileAsyncApi(model)
  assert.throws(() => events.send('publishOrder', input), /trace\/id/)
  assert.throws(() => events.send('publishOrder', { ...input, headers: { 'trace/id': 'bad' } }), /uuid/)
  const id = '8f919e3a-8629-4678-9de2-82244266d00c'
  const sent = events.send('publishOrder', { ...input, headers: { 'trace/id': id } })
  assert.equal(sent.correlationId, id)
  assert.equal(sent.contentType, 'application/cloudevents+json')
})
test('each message must match exactly once throughout its channel and belong to the operation', () => {
  const model = edit(
    (d) =>
      (d.channels.orders.messages.Cancelled = {
        payload: { type: 'object', required: ['cancel'], properties: { cancel: { const: true } } },
      }),
  )
  const events = compileAsyncApi(model)
  assert.throws(() => events.send('publishOrder', { ...input, payload: { cancel: true } }), /outside/)
  assert.throws(
    () => events.send('publishOrder', { ...input, payload: { ...input.payload, cancel: true } }),
    /Ambiguous/,
  )
  assert.equal(
    events.receive('readOrder', { address: 'orders.us.created', payload: { cancel: true } }).messageId,
    'Cancelled',
  )
})
test('template defaults, repeated parameters, dynamic addresses and escaped channel names', () => {
  const events = compileAsyncApi(
    edit((d) => {
      d.channels.orders.address = '{region}.orders.{region}'
      d.channels.orders.parameters.region.default = 'us'
      d.channels['a/b~c'] = d.channels.orders
      delete d.channels.orders
      for (const op of Object.values(d.operations)) op.channel.$ref = '#/channels/a~1b~0c'
      d.operations.publishOrder.messages[0].$ref = '#/channels/a~1b~0c/messages/OrderCreated'
    }),
  )
  assert.equal(events.send('publishOrder', { payload: input.payload }).address, 'us.orders.us')
  assert.throws(
    () => events.receive('readOrder', { address: 'eu.orders.us', payload: input.payload }),
    /Repeated/,
  )
  const dynamic = compileAsyncApi(
    edit((d) => {
      d.channels.orders.address = null
      delete d.channels.orders.parameters
    }),
  )
  assert.throws(() => dynamic.send('publishOrder', { payload: input.payload }), /runtime address/)
  assert.equal(
    dynamic.send('publishOrder', { payload: input.payload, address: 'inbox.42' }).address,
    'inbox.42',
  )
})
test('channel enums disambiguate dotted values on either side of a separator', () => {
  const cities = { enum: ['St.Gallen', 'é', 'e\u0301', '駅+(東)'] }
  const stations = { enum: ['Mühle', '🛞', '東口'] }
  for (const declarations of [
    { city: {}, station: stations },
    { city: cities, station: {} },
    { city: { enum: ['St', ...cities.enum] }, station: stations },
  ]) {
    const events = compileAsyncApi(
      edit((d) => {
        d.channels.orders.address = 'moves.{city}.{station}'
        d.channels.orders.parameters = declarations
      }),
    )
    for (const [name, station] of [
      ['St.Gallen', 'Mühle'],
      ['é', '🛞'],
      ['e\u0301', '🛞'],
      ['駅+(東)', '東口'],
    ]) {
      const parameters = { city: name, station }
      const address = 'moves.' + name + '.' + station
      const sent = events.send('publishOrder', { ...input, parameters })
      assert.equal(sent.address, address)
      assert.deepEqual(sent.parameters, parameters)
      const received = events.receive('readOrder', { address, payload: input.payload })
      assert.deepEqual(received, sent)
    }
    assert.throws(
      () => events.receive('readOrder', { address: 'moves.Unknown.West', payload: input.payload }),
      /Invalid channel parameter/,
    )
  }
})

test('repeated channel values select matching segments, including dots and literal digits', () => {
  const events = compileAsyncApi(
    edit((d) => {
      d.channels.orders.address = '{region}.{region}3.{region}'
      d.channels.orders.parameters.region = { default: 'São.Paulo' }
    }),
  )
  const sent = events.send('publishOrder', { payload: input.payload })
  assert.equal(sent.address, 'São.Paulo.São.Paulo3.São.Paulo')
  assert.deepEqual(sent.parameters, { region: 'São.Paulo' })
  assert.deepEqual(events.receive('readOrder', sent), sent)
  assert.throws(
    () => events.receive('readOrder', { ...sent, address: 'São.Paulo.São.Paulo3.São.Pedro' }),
    /Repeated channel parameter values differ/,
  )
})

test('unconstrained channel parameters keep the shortest matching prefix', () => {
  const events = compileAsyncApi(
    edit((d) => {
      d.channels.orders.address = '{region}.{station}'
      d.channels.orders.parameters = { region: {}, station: {} }
    }),
  )
  const first = events.receive('readOrder', { address: 'a.b.c', payload: input.payload })
  assert.deepEqual(first.parameters, { region: 'a', station: 'b.c' })
  assert.throws(
    () => events.send('publishOrder', { ...input, parameters: { region: 'a.b', station: 'c' } }),
    /Ambiguous channel parameters/,
  )
})

test('resolves recursive data under a property and validates each level', () => {
  const events = compileAsyncApi(
    edit((d) => {
      d.components.schemas.Order.properties.child = { $ref: '#/components/schemas/Order' }
    }),
  )
  const data = { ...input.payload.data, child: input.payload.data }
  const sent = events.send('publishOrder', { ...input, payload: { ...input.payload, data } })
  assert.equal(sent.payload.data.child.totalCents, 510)
  assert.throws(
    () =>
      events.send('publishOrder', {
        ...input,
        payload: { ...input.payload, data: { ...data, child: {} } },
      }),
    /child/,
  )
})
test('invalid references, channel selectors and parameter declarations produce path diagnostics', () => {
  const changes = [
    (d) => (d.asyncapi = '2.6.0'),
    (d) => delete d.info.title,
    (d) => (d.channels.orders.address = 'orders.{unknown}'),
    (d) => (d.channels.orders.parameters.region.default = 'cn'),
    (d) => (d.operations.readOrder.channel.$ref = '#/components/channels/orders'),
    (d) => (d.operations.readOrder.channel.$ref = '#/channels/orders~2bad'),
    (d) => (d.operations.readOrder.channel.$ref = 'https://example.org/external.json'),
    (d) => (d.operations.publishOrder.messages[0].$ref = '#/components/messages/OrderCreated'),
    (d) => (d.channels.orders.messages.OrderCreated.$ref = '#/components/schemas/Order'),
    (d) => (d.channels.orders.messages.OrderCreated.$ref = '#/channels/orders/messages/OrderCreated'),
    (d) => (d.components.messages.OrderCreated.headers = { type: 'string' }),
    (d) => (d.components.schemas.Event = { $ref: '#/components/schemas/Event' }),
    (d) => (d.components.schemas.Event = { anyOf: [{ $ref: '#/components/schemas/Event' }] }),
    (d) => (d.components.schemas.Event.properties.data.$ref = '#/components/schemas/Unknown'),
  ]
  for (const change of changes) {
    const issues = validateAsyncApi(edit(change))
    assert.ok(issues.length > 0, change.toString())
    assert.ok(issues[0].message.length > 0)
    assert.doesNotMatch(issues[0].message, /call stack/)
  }
  assert.deepEqual(validateAsyncApi(source), [])
  assert.throws(() => parseAsyncApi('asyncapi: 3.0.0\nasyncapi: 3.1.0'), /unique/)
  assert.throws(() => parseAsyncApi('['), AsyncApiError)
})

test('a Draft 7 payload can reference its own definitions and reports mismatches at the nested path', () => {
  const events = compileAsyncApi(
    edit((d) => {
      d.components.messages.OrderCreated.payload = {
        schemaFormat: 'application/schema+json;version=draft-07',
        schema: {
          type: 'object',
          required: ['id'],
          definitions: { id: { type: 'string', pattern: '^[0-9]+$' } },
          properties: { id: { $ref: '#/definitions/id' } },
        },
      }
    }),
  )
  assert.equal(events.send('publishOrder', { ...input, payload: { id: '42' } }).correlationId, '42')
  assert.throws(() => events.send('publishOrder', { ...input, payload: { id: 42 } }), /payload\/id/)
})

test('bound operations validate at the transport boundary and preserve delivery results', async () => {
  const calls = []
  const wire = api.bind({
    encode(message) {
      calls.push('encode')
      return { topic: message.address, value: message.payload, trace: message.correlationId }
    },
    decode(packet) {
      calls.push('decode')
      return { address: packet.topic, payload: packet.value }
    },
  })
  await assert.rejects(wire.publish('publishOrder', { ...input, payload: {} }, () => calls.push('sent')))
  assert.throws(() => wire.receive('publishOrder', {}), /receive operation/)
  await assert.rejects(wire.consume('missing', [], () => {}), /Unknown operation/)
  assert.deepEqual(calls, [])
  const sent = await wire.publish('publishOrder', input, async (record) => record)
  assert.equal(sent.topic, 'orders.eu.created')
  assert.equal(sent.trace, input.payload.id)
  assert.deepEqual(wire.receive('readOrder', sent), api.send('publishOrder', input))
  assert.throws(() => wire.receive('readOrder', { ...sent, value: {} }), /payload/)
  assert.deepEqual(calls, ['encode', 'decode', 'decode'])
})

test('bound consumers close the broker iterator on a decode or handler error and await every record', async () => {
  const good = api.send('publishOrder', input)
  for (const fail of ['decode', 'schema', 'handler']) {
    const events = []
    const wire = api.bind({
      encode: (m) => m,
      decode(i) {
        events.push('decode' + i)
        if (fail === 'decode' && i === 1) { throw new Error('invalid wire record') }
        return fail === 'schema' && i === 1 ? { ...good, payload: {} } : good
      },
    })
    async function* packets() {
      try {
        for (let i = 0; i < 3; i++) {
          events.push('pull' + i)
          yield i
        }
      } finally {
        events.push('close')
      }
    }
    let count = 0
    await assert.rejects(wire.consume('readOrder', packets(), async (message) => {
      assert.equal(message.correlationId, input.payload.id)
      await new Promise((resolve) => setImmediate(resolve))
      if (count++) { throw new Error('handler') }
      events.push('handled')
    }), { decode: /invalid wire record/, schema: /payload/, handler: /handler/ }[fail])
    assert.deepEqual(events, ['pull0', 'decode0', 'handled', 'pull1', 'decode1', 'close'])
  }
})
