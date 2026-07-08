const kafka = require('../shared/kafka')
const TOPICS = require('../shared/topics')

async function main() {
  const admin = kafka.admin()
  await admin.connect()
  console.log('[Setup] Connected to Kafka admin')

  const topicConfigs = Object.values(TOPICS).map(topic => ({
    topic,
    numPartitions: 1,
    replicationFactor: 1,
  }))

  const created = await admin.createTopics({ topics: topicConfigs, waitForLeaders: true })
  if (created) {
    console.log('[Setup] Topics created:')
    Object.values(TOPICS).forEach(t => console.log(`         - ${t}`))
  } else {
    console.log('[Setup] Topics already exist, skipping creation')
  }

  await admin.disconnect()
  console.log('[Setup] Ready.')
}

main().catch(err => {
  console.error('[Setup] Failed:', err.message)
  process.exit(1)
})
