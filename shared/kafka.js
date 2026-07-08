const { Kafka, logLevel } = require('kafkajs')

module.exports = new Kafka({
  clientId: 'ecommerce-poc',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  logLevel: logLevel.WARN,
})