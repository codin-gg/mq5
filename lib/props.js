const PKT = Object.freeze({
  CONNECT: 1 << 0,
  CONNACK: 1 << 1,
  PUBLISH: 1 << 2,
  PUBACK: 1 << 3,
  PUBREC: 1 << 4,
  PUBREL: 1 << 5,
  PUBCOMP: 1 << 6,
  SUBSCRIBE: 1 << 7,
  SUBACK: 1 << 8,
  UNSUBSCRIBE: 1 << 9,
  UNSUBACK: 1 << 10,
  DISCONNECT: 1 << 11,
  AUTH: 1 << 12
})

const ACKS = PKT.PUBACK | PKT.PUBREC | PKT.PUBREL | PKT.PUBCOMP | PKT.SUBACK | PKT.UNSUBACK
const ALL = PKT.CONNECT | PKT.CONNACK | PKT.PUBLISH | ACKS | PKT.SUBSCRIBE | PKT.UNSUBSCRIBE | PKT.DISCONNECT | PKT.AUTH

// [id, name, kind, mask]
const REGISTRY = [
  [0x01, 'payloadFormatIndicator', 'byte', PKT.PUBLISH],
  [0x02, 'messageExpiryInterval', 'u32', PKT.PUBLISH],
  [0x03, 'contentType', 'utf8', PKT.PUBLISH],
  [0x08, 'responseTopic', 'utf8', PKT.PUBLISH],
  [0x09, 'correlationData', 'binary', PKT.PUBLISH],
  [0x0b, 'subscriptionIdentifier', 'varint', PKT.PUBLISH | PKT.SUBSCRIBE],
  [0x11, 'sessionExpiryInterval', 'u32', PKT.CONNECT | PKT.CONNACK | PKT.DISCONNECT],
  [0x12, 'assignedClientIdentifier', 'utf8', PKT.CONNACK],
  [0x13, 'serverKeepAlive', 'u16', PKT.CONNACK],
  [0x15, 'authenticationMethod', 'utf8', PKT.CONNECT | PKT.CONNACK | PKT.AUTH],
  [0x16, 'authenticationData', 'binary', PKT.CONNECT | PKT.CONNACK | PKT.AUTH],
  [0x17, 'requestProblemInformation', 'byte', PKT.CONNECT],
  [0x18, 'willDelayInterval', 'u32', 0],
  [0x19, 'requestResponseInformation', 'byte', PKT.CONNECT],
  [0x1a, 'responseInformation', 'utf8', PKT.CONNACK],
  [0x1c, 'serverReference', 'utf8', PKT.CONNACK | PKT.DISCONNECT],
  [0x1f, 'reasonString', 'utf8', PKT.CONNACK | ACKS | PKT.DISCONNECT | PKT.AUTH],
  [0x21, 'receiveMaximum', 'u16', PKT.CONNECT | PKT.CONNACK],
  [0x22, 'topicAliasMaximum', 'u16', PKT.CONNECT | PKT.CONNACK],
  [0x23, 'topicAlias', 'u16', PKT.PUBLISH],
  [0x24, 'maximumQoS', 'byte', PKT.CONNACK],
  [0x25, 'retainAvailable', 'byte', PKT.CONNACK],
  [0x26, 'userProperties', 'pair', ALL],
  [0x27, 'maximumPacketSize', 'u32', PKT.CONNECT | PKT.CONNACK],
  [0x28, 'wildcardSubscriptionAvailable', 'byte', PKT.CONNACK],
  [0x29, 'subscriptionIdentifierAvailable', 'byte', PKT.CONNACK],
  [0x2a, 'sharedSubscriptionAvailable', 'byte', PKT.CONNACK]
]

export const PROP_BY_ID = new Map(REGISTRY.map(([id, name, kind, mask]) => [id, { id, name, kind, mask }]))
export const PROP_BY_NAME = new Map(REGISTRY.map(([id, name, kind, mask]) => [name, { id, name, kind, mask }]))
export { PKT }
