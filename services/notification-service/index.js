const kafka = require('../../shared/kafka')
const TOPICS = require('../../shared/topics')
const { parsePayload } = require('../../shared/message')

const consumer = kafka.consumer({ groupId: 'notification-service-group' })

const log = (msg) => console.log(`[NotificationService] ${msg}`)

const SEPARATOR = '─'.repeat(55)

function notifySuccess(payload) {
  console.log(`\n${SEPARATOR}`)
  console.log(`  ORDER COMPLETED`)
  console.log(SEPARATOR)
  console.log(`  Order ID    : ${payload.orderId}`)
  console.log(`  Customer    : ${payload.customerName} (${payload.customerId})`)
  console.log(`  Amount      : $${payload.total.toFixed(2)}`)
  console.log(`  Transaction : ${payload.transactionId}`)
  console.log(`  Notified at : ${new Date().toISOString()}`)
  console.log(`${SEPARATOR}\n`)
}

function notifyFailure(payload) {
  console.log(`\n${SEPARATOR}`)
  console.log(`  ORDER FAILED`)
  console.log(SEPARATOR)
  console.log(`  Order ID    : ${payload.orderId}`)
  console.log(`  Customer    : ${payload.customerName} (${payload.customerId})`)
  console.log(`  Amount      : $${payload.total ? payload.total.toFixed(2) : 'N/A'}`)
  console.log(`  Reason      : ${payload.reason}`)
  console.log(`  Notified at : ${new Date().toISOString()}`)
  console.log(`${SEPARATOR}\n`)
}

async function start() {
  await consumer.connect()
  log('Connected to Kafka.')

  await consumer.subscribe({
    topics: [TOPICS.ORDER_COMPLETED, TOPICS.ORDER_FAILED],
    fromBeginning: false,
  })

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const payload = parsePayload(message)
      if (topic === TOPICS.ORDER_COMPLETED) {
        notifySuccess(payload)
      } else {
        notifyFailure(payload)
      }
    },
  })
}

start().catch(err => {
  console.error('[NotificationService] Fatal error:', err)
  process.exit(1)
})
