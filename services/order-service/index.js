const kafka = require('../../shared/kafka')
const TOPICS = require('../../shared/topics')
const SCHEMA = require('../../shared/schema')
const { parsePayload } = require('../../shared/message')
const seedOrders = require('./data')

const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'order-service-group' })

// In-memory order state
const orders = new Map(seedOrders.map(o => [o.id, { ...o, status: 'PENDING' }]))

const log = (msg) => console.log(`[OrderService]  ${msg}`)

async function publish(topic, key, schemaPayload) {
  await producer.send({
    topic,
    messages: [{ key, value: JSON.stringify(schemaPayload) }],
  })
  log(`>> ${topic} | ${key}`)
}

async function publishSeedOrders() {
  log('Publishing seed orders to Kafka...')
  for (const order of seedOrders) {
    await publish(TOPICS.ORDER_CREATED, order.id, SCHEMA.orderCreated(order))
    await new Promise(r => setTimeout(r, 800)) // stagger to make logs readable
  }
  log(`${seedOrders.length} orders published.`)
}

async function startConsumer() {
  await consumer.subscribe({
    topics: [
      TOPICS.INVENTORY_INSUFFICIENT,
      TOPICS.PAYMENT_PROCESSED,
      TOPICS.PAYMENT_FAILED,
    ],
    fromBeginning: false,
  })

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = parsePayload(message)
      const order = orders.get(data.orderId)
      if (!order) return

      if (topic === TOPICS.INVENTORY_INSUFFICIENT || topic === TOPICS.PAYMENT_FAILED) {
        order.status = 'FAILED'
        order.failureReason = data.reason
        log(`Order ${order.id} FAILED — ${data.reason}`)
        await publish(TOPICS.ORDER_FAILED, order.id, SCHEMA.orderFailed({
          orderId:      order.id,
          customerId:   order.customerId,
          customerName: order.customerName,
          total:        order.total,
          reason:       data.reason,
        }))
      } else if (topic === TOPICS.PAYMENT_PROCESSED) {
        order.status = 'COMPLETED'
        order.transactionId = data.transactionId
        log(`Order ${order.id} COMPLETED — txn: ${data.transactionId}`)
        await publish(TOPICS.ORDER_COMPLETED, order.id, SCHEMA.orderCompleted({
          orderId:       order.id,
          customerId:    order.customerId,
          customerName:  order.customerName,
          total:         order.total,
          transactionId: data.transactionId,
        }))
      }
    },
  })
}

async function start() {
  await producer.connect()
  await consumer.connect()
  log('Connected to Kafka.')
  await startConsumer()
  // Give other services time to connect before seeding
  await new Promise(r => setTimeout(r, 3000))
  await publishSeedOrders()
}

start().catch(err => {
  console.error('[OrderService] Fatal error:', err)
  process.exit(1)
})
