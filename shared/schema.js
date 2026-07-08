// Builds Kafka Connect JSON schema envelopes required by the JDBC Sink connector.
// Without these, the connector cannot infer column types and will refuse to write.
//
// Wire format: { schema: { type, name, fields }, payload: { ...data } }
// The items[] array is serialized to a JSON string because JDBC Sink cannot
// handle nested arrays — consumers reconstruct the array via parsePayload().

const F = (field, type, optional = false) => ({ field, type, optional })

function wrap(name, fields, payload) {
  return {
    schema: { type: 'struct', name, optional: false, fields },
    payload,
  }
}

module.exports = {
  orderCreated: (order) => wrap('order_created', [
    F('orderId',      'string'),
    F('customerId',   'string'),
    F('customerName', 'string'),
    F('items',        'string'),   // JSON-serialized array
    F('total',        'double'),
  ], {
    orderId:      order.id,        // seed data uses `id`; normalize to `orderId` on the wire
    customerId:   order.customerId,
    customerName: order.customerName,
    items:        JSON.stringify(order.items),
    total:        order.total,
  }),

  orderCompleted: (payload) => wrap('order_completed', [
    F('orderId',       'string'),
    F('customerId',    'string'),
    F('customerName',  'string'),
    F('total',         'double'),
    F('transactionId', 'string'),
  ], payload),

  orderFailed: (payload) => wrap('order_failed', [
    F('orderId',      'string'),
    F('customerId',   'string', true),
    F('customerName', 'string', true),
    F('total',        'double', true),
    F('reason',       'string'),
  ], payload),

  inventoryReserved: (payload) => wrap('inventory_reserved', [
    F('orderId',      'string'),
    F('customerId',   'string'),
    F('customerName', 'string'),
    F('items',        'string'),
    F('total',        'double'),
  ], {
    ...payload,
    items: Array.isArray(payload.items) ? JSON.stringify(payload.items) : payload.items,
  }),

  inventoryInsufficient: (payload) => wrap('inventory_insufficient', [
    F('orderId', 'string'),
    F('reason',  'string'),
  ], payload),

  paymentProcessed: (payload) => wrap('payment_processed', [
    F('orderId',       'string'),
    F('customerId',    'string'),
    F('transactionId', 'string'),
    F('amount',        'double'),
  ], payload),

  paymentFailed: (payload) => wrap('payment_failed', [
    F('orderId', 'string'),
    F('reason',  'string'),
  ], payload),
}
