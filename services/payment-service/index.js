const kafka = require('../../shared/kafka')
const TOPICS = require('../../shared/topics')
const SCHEMA = require('../../shared/schema')
const { parsePayload } = require('../../shared/message')

const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'payment-service-group' })

const log = (msg) => console.log(`[PaymentService]  ${msg}`)

// Customers whose payments are pre-configured to fail (simulate declined cards)
const DECLINED_CUSTOMERS = new Set(['CUST-004'])

async function publish(topic, key, schemaPayload) {
  await producer.send({
    topic,
    messages: [{ key, value: JSON.stringify(schemaPayload) }],
  })
  log(`>> ${topic} | ${key}`)
}

function processPayment(customerId, amount) {
  if (DECLINED_CUSTOMERS.has(customerId)) {
    return { success: false, reason: 'Card declined by issuing bank' }
  }
  // Simulate ~200ms processing latency
  return {
    success: true,
    transactionId: `TXN-${Date.now()}-${customerId}`,
    amount,
  }
}

async function start() {
  await producer.connect()
  await consumer.connect()
  log('Connected to Kafka.')

  await consumer.subscribe({ topics: [TOPICS.INVENTORY_RESERVED], fromBeginning: false })

  await consumer.run({
    eachMessage: async ({ message }) => {
      const payload = parsePayload(message)
      log(`Processing payment for order ${payload.orderId} — $${payload.total}`)

      await new Promise(r => setTimeout(r, 200)) // simulate async payment gateway

      const result = processPayment(payload.customerId, payload.total)

      if (result.success) {
        log(`Payment APPROVED for order ${payload.orderId} — txn: ${result.transactionId}`)
        await publish(TOPICS.PAYMENT_PROCESSED, payload.orderId, SCHEMA.paymentProcessed({
          orderId:       payload.orderId,
          customerId:    payload.customerId,
          transactionId: result.transactionId,
          amount:        result.amount,
        }))
      } else {
        log(`Payment DECLINED for order ${payload.orderId}: ${result.reason}`)
        await publish(TOPICS.PAYMENT_FAILED, payload.orderId, SCHEMA.paymentFailed({
          orderId: payload.orderId,
          reason:  result.reason,
        }))
      }
    },
  })
}

start().catch(err => {
  console.error('[PaymentService] Fatal error:', err)
  process.exit(1)
})
