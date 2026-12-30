import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { connect, headers } from '@nats-io/transport-node'
import { generateClient } from 'asyncapi-typescript'

// Use the same public entry points as a package consumer. Sibling builds are convenient during development.
async function sibling(name, file = 'index', entry = name) {
  let url
  try {
    url = import.meta.resolve(entry)
  } catch {
    url = new URL('../../' + name + '/dist/' + file + '.js', import.meta.url).href
  }
  return import(url)
}
const ce = await sibling('cloudevents-typescript')
const { createNatsServer } = await sibling('nats-typescript')
const { createKafkaTestBroker } = await sibling(
  'kafka-platform',
  'testing/index',
  'kafka-platform/testing',
)
const dir = await mkdtemp(join(process.cwd(), '.broker-check-'))
const count = Number(process.env.ORDERS ?? 96)
assert.ok(Number.isSafeInteger(count) && count > 0 && count <= 50000)
try {
  const schema = await readFile(new URL('../examples/orders.yaml', import.meta.url), 'utf8')
  const filename = join(dir, 'orders.mts')
  await writeFile(filename, generateClient(schema))
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        exactOptionalPropertyTypes: true,
        module: 'NodeNext',
        target: 'ES2023',
      },
      files: ['orders.mts'],
    }),
  )
  execFileSync(process.execPath, [join(process.cwd(), 'node_modules/typescript/bin/tsc'), '-p', dir], {
    stdio: 'inherit',
  })
  const client = await import(pathToFileURL(join(dir, 'orders.mjs')))
  const extensionTypes = { priority: 'integer' }
  const bindings = ['binary', 'structured'].map((mode) => ({
    nats: client.bind(ce.natsBinding({ headers, mode, extensionTypes })),
    kafka: client.bind(ce.kafkaBinding({ mode, extensionTypes, key: (event) => event.id })),
  }))
  const server = createNatsServer({ port: 0, dataDirectory: join(dir, 'nats') })
  const { port } = await server.listen()
  let nc, broker, consumer
  try {
    nc = await connect({ servers: '127.0.0.1:' + port, reconnect: false })
    const subscription = nc.subscribe('orders.eu.created', { max: count, timeout: 15000 })
    await nc.flush()
    const expected = []
    for (let i = 0; i < count; ++i) {
      const id = String(9007199254740992n + BigInt(i))
      const payload = ce.cloudEvent({
        id,
        source: '/checkout',
        type: 'com.example.order.created',
        subject: 'order € ' + i,
        data: { orderId: id, totalCents: i * 100 + 99 },
        extensions: { priority: i % 4 },
      })
      expected.push(payload)
      await bindings[i % 2].nats.publish(
        'publishOrder',
        {
          parameters: { region: 'eu' },
          headers: { trace: id, via: ['checkout', 'billing'] },
          payload: ce.toStructuredObject(payload),
        },
        ({ subject, data, headers }) => nc.publish(subject, data, { headers }),
      )
    }
    await nc.flush()
    const messages = []
    for await (const msg of subscription) {
      const order = bindings[0].nats.receive('readOrder', msg)
      assert.deepEqual(order.payload, ce.toStructuredObject(expected[messages.length]))
      assert.equal(order.headers.trace, order.correlationId)
      messages.push(bindings[1 - (messages.length % 2)].kafka.send('publishOrder', order))
    }
    assert.equal(messages.length, count)
    broker = await createKafkaTestBroker({ brokerOptions: { offsetsTopicPartitions: 1 } })
    const kafka = broker.client()
    for (let i = 0; i < count; i += 256) {
      await kafka.send({ topic: 'orders.eu.created', messages: messages.slice(i, i + 256) })
    }
    consumer = kafka.consumer({ groupId: 'orders-audit', autoOffsetReset: 'earliest' })
    await consumer.subscribe(['orders.eu.created'])
    const received = []
    const deadline = Date.now() + 30000
    async function* read() {
      while (received.length < count && Date.now() < deadline) {
        for (const record of await consumer.poll()) {
          assert.equal(new TextDecoder().decode(record.key), expected[received.length].id)
          yield record
        }
      }
    }
    assert.equal(
      await bindings[0].kafka.consume('readOrder', read(), (message) => {
        assert.equal(message.parameters.region, 'eu')
        assert.equal(message.correlationId, message.payload.id)
        assert.deepEqual(message.headers, { trace: message.correlationId, via: ['checkout', 'billing'] })
        received.push(ce.fromStructuredObject(message.payload))
      }),
      count,
    )
    assert.deepEqual(received, expected)
    await consumer.commit()
    console.log('Verified', count, 'orders through generated TypeScript, CloudEvents, NATS and Kafka')
  } finally {
    try {
      await consumer?.close()
    } finally {
      try {
        await broker?.close()
      } finally {
        try {
          await nc?.close()
        } finally {
          await server.close()
        }
      }
    }
  }
} finally {
  await rm(dir, { recursive: true, force: true })
}
