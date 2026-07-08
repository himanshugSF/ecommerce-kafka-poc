const kafka = require('../../shared/kafka')
const TOPICS = require('../../shared/topics')
const SCHEMA = require('../../shared/schema')
const { parsePayload } = require('../../shared/message')
const inventory = require('./data')

const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: 'inventory-service-group' })

const log = (msg) => console.log(`[InventoryService] ${msg}`)

async function publish(topic, key, schemaPayload) {
  await producer.send({
    topic,
    messages: [{ key, value: JSON.stringify(schemaPayload) }],
  })
  log(`>> ${topic} | ${key}`)
}

function reserveStock(items) {
  for (const item of items) {
    const product = inventory[item.productId]
    if (!product) {
      return { ok: false, reason: `Product not found: ${item.productId}` }
    }
    if (product.stock < item.quantity) {
      return {
        ok: false,
        reason: `Insufficient stock for "${product.name}" — requested: ${item.quantity}, available: ${product.stock}`,
      }
    }
  }
  // All checks passed — deduct stock
  for (const item of items) {
    inventory[item.productId].stock -= item.quantity
  }
  return { ok: true }
}

async function start() {
  await producer.connect()
  await consumer.connect()
  log('Connected to Kafka.')

  await consumer.subscribe({ topics: [TOPICS.ORDER_CREATED], fromBeginning: false })

  await consumer.run({
    eachMessage: async ({ message }) => {
      // parsePayload unwraps the schema envelope and restores items[] from JSON string
      const order = parsePayload(message)
      log(`Checking stock for order ${order.orderId} (${order.items.length} item(s))`)

      const result = reserveStock(order.items)

      if (result.ok) {
        log(`Stock reserved for order ${order.orderId}`)
        await publish(TOPICS.INVENTORY_RESERVED, order.orderId, SCHEMA.inventoryReserved({
          orderId:      order.orderId,
          customerId:   order.customerId,
          customerName: order.customerName,
          items:        order.items,
          total:        order.total,
        }))
      } else {
        log(`Stock check FAILED for order ${order.orderId}: ${result.reason}`)
        await publish(TOPICS.INVENTORY_INSUFFICIENT, order.orderId, SCHEMA.inventoryInsufficient({
          orderId: order.orderId,
          reason:  result.reason,
        }))
      }
    },
  })
}

start().catch(err => {
  console.error('[InventoryService] Fatal error:', err)
  process.exit(1)
})
