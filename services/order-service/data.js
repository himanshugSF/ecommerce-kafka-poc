// Static seed orders — published to Kafka at startup
module.exports = [
  {
    id: 'ORDER-001',
    customerId: 'CUST-001',
    customerName: 'Alice Johnson',
    items: [
      { productId: 'PROD-001', name: 'Laptop',     quantity: 1, price: 999.99 },
      { productId: 'PROD-002', name: 'Headphones', quantity: 2, price: 79.99  },
    ],
    total: 1159.97,
  },
  {
    id: 'ORDER-002',
    customerId: 'CUST-002',
    customerName: 'Bob Smith',
    items: [
      { productId: 'PROD-003', name: 'Mechanical Keyboard', quantity: 1, price: 129.99 },
    ],
    total: 129.99,
  },
  {
    id: 'ORDER-003',
    customerId: 'CUST-003',
    customerName: 'Carol White',
    items: [
      { productId: 'PROD-004', name: 'Gaming Mouse', quantity: 5, price: 39.99 }, // out of stock
    ],
    total: 199.95,
  },
  {
    id: 'ORDER-004',
    customerId: 'CUST-004',
    customerName: 'Dave Brown',  // payment will be declined
    items: [
      { productId: 'PROD-005', name: 'Monitor', quantity: 1, price: 399.99 },
    ],
    total: 399.99,
  },
  {
    id: 'ORDER-005',
    customerId: 'CUST-005',
    customerName: 'Eve Davis',
    items: [
      { productId: 'PROD-002', name: 'Headphones', quantity: 1, price: 79.99 },
      { productId: 'PROD-003', name: 'Mechanical Keyboard', quantity: 1, price: 129.99 },
    ],
    total: 209.98,
  },
]
