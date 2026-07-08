// POSTs each connector config in setup/connectors/ to the Kafka Connect REST API.
// Uses PUT /connectors/{name}/config so it's idempotent (create or update).
// Retries until Kafka Connect is ready — the JDBC plugin download on first start takes ~2-3 min.

const http = require('http')
const fs = require('fs')
const path = require('path')

const HOST = process.env.KAFKA_CONNECT_HOST || 'localhost'
const PORT = 8083
const MAX_RETRIES = 20
const RETRY_DELAY_MS = 5000

function put(name, config) {
  return new Promise((resolve, reject) => {
    const body = JSON.stringify(config)
    const req = http.request({
      hostname: HOST,
      port: PORT,
      path: `/connectors/${name}/config`,
      method: 'PUT',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body),
      },
    }, (res) => {
      let data = ''
      res.on('data', chunk => data += chunk)
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          resolve(JSON.parse(data))
        } else {
          reject(new Error(`HTTP ${res.statusCode}: ${data}`))
        }
      })
    })
    req.on('error', reject)
    req.write(body)
    req.end()
  })
}

async function waitForConnect() {
  for (let i = 1; i <= MAX_RETRIES; i++) {
    try {
      await new Promise((resolve, reject) => {
        const req = http.get({ hostname: HOST, port: PORT, path: '/connectors' }, (res) => {
          res.resume()
          res.statusCode === 200 ? resolve() : reject(new Error(`Status ${res.statusCode}`))
        })
        req.on('error', reject)
        req.end()
      })
      console.log('[Connect] Kafka Connect is ready.')
      return
    } catch (_) {
      console.log(`[Connect] Waiting for Kafka Connect... (${i}/${MAX_RETRIES})`)
      await new Promise(r => setTimeout(r, RETRY_DELAY_MS))
    }
  }
  throw new Error('Kafka Connect did not become ready in time')
}

async function main() {
  await waitForConnect()

  const dir = path.join(__dirname, 'connectors')
  const files = fs.readdirSync(dir).filter(f => f.endsWith('.json')).sort()

  for (const file of files) {
    const { name, config } = JSON.parse(fs.readFileSync(path.join(dir, file), 'utf8'))
    try {
      await put(name, config)
      console.log(`[Connect] Registered: ${name}`)
    } catch (err) {
      console.error(`[Connect] Failed to register ${name}: ${err.message}`)
      process.exit(1)
    }
  }

  console.log(`[Connect] All ${files.length} connectors registered.`)
}

main()
