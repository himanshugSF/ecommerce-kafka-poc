// Unwraps a Kafka Connect JSON schema envelope produced by shared/schema.js.
// Falls back to plain JSON so services stay compatible during partial rollouts.
// Also reconstructs the items[] array from its serialized string form.

function parsePayload(message) {
  const raw = JSON.parse(message.value.toString())
  const payload = raw.payload !== undefined ? raw.payload : raw
  if (payload.items && typeof payload.items === 'string') {
    try { payload.items = JSON.parse(payload.items) } catch (_) {}
  }
  return payload
}

module.exports = { parsePayload }
