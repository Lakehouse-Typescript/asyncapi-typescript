// Run `npm run demo` from the repository root.

import { readFileSync } from 'node:fs'
import { compileAsyncApi } from 'asyncapi-typescript'

const api = compileAsyncApi(readFileSync(new URL('./orders.yaml', import.meta.url), 'utf8'))
const payload = {
  specversion: '1.0',
  source: '/checkout',
  type: 'com.example.order.created',
  id: 'order-9007199254740993',
  data: { orderId: '9007199254740993', totalCents: 2499 },
}
const queue = []
await api.publish('publishOrder', { parameters: { region: 'eu' }, payload }, (message) =>
  queue.push(message),
)
await api.consume('readOrder', queue, ({ address, correlationId, payload }) => {
  console.log(address, correlationId, payload.data.totalCents)
})
