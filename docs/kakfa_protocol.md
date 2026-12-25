# Kafka Protocol Notes

A Kafka message consists of three parts:

1. **Message size**
2. **Header**
3. **Body**

## Message size

The `message_size` field is a 32-bit signed integer that specifies the size of
the header and body in bytes. All integers in the Kafka protocol use
big-endian byte order.

For example, a message size of `2` is encoded as:

```text
00 00 00 02
```

## Headers

### Response header v0

Response header v0 contains one field, `correlation_id`. This 32-bit integer
lets clients match responses to their original requests.

### Request header v2

The request header carries metadata about a request. For this stage, the
relevant format is request header v2:

| Field | Data type | Size (bytes) | Description |
| --- | --- | ---: | --- |
| `request_api_key` | `INT16` | 2 | API key for the request |
| `request_api_version` | `INT16` | 2 | Version of the API for the request |
| `correlation_id` | `INT32` | 4 | Unique identifier for the request |
| `client_id` | `NULLABLE_STRING` | Variable | Client ID for the request |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Variable | Optional tagged fields |

See the [Kafka protocol documentation](https://kafka.apache.org/42/design/protocol/#protocol-primitive-types)
for details about protocol primitive types.
