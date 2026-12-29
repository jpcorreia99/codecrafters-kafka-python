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


## API versioning

Each API supports multiple versions to allow schemas to evolve over time:

- Requests use the request_api_version header field to specify which version they're using.
- Responses use the same version as the request when that version is supported. For example, a Produce Request (Version: 3) should receive a Produce Response (Version: 3) back.
- Each API's version history is independent. Produce (Version: 10) is unrelated to Fetch (Version: 10).

### The ApiVersions API

The ApiVersions API returns the broker's supported API versions. For example, it might indicate that the broker supports Produce versions 5-11, Fetch versions 0-3, and so on.

#### The `error_code` field

The ApiVersions response body begins with a 16-bit signed integer called the error_code. This field indicates if an error occurred with the request. It's set to 0 if there was no error. For all possible error codes, see the error codes chart. https://kafka.apache.org/42/design/protocol/#error-codes

Example request:

```text
00 00 00 23  // message_size:        35
00 12        // request_api_key:     18 -> ID OF ApiVersions request
67 4a        // request_api_version: 26442
4f 74 d2 8b  // correlation_id:      1333056139
...
```

### The DescribeTopicPartitions API (recap)

#### Response header v1

Earlier stages used response header v0, which contains only the correlation ID. Response header v1 adds tagged fields:

| Field | Data type | Description |
| --- | --- | --- |
| `correlation_id` | `INT32` | Matches the request's correlation ID |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

#### Response body

The DescribeTopicPartitions response body contains:

| Field | Data type | Description |
| --- | --- | --- |
| `throttle_time_ms` | `INT32` | Throttle time in milliseconds (use 0) |
| `topics` | `COMPACT_ARRAY` | Array of topic metadata |
| `next_cursor` | `NULLABLE_INT8` | Pagination cursor (use -1 for null) |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

Each entry in the `topics` array contains:

| Field | Data type | Description |
| --- | --- | --- |
| `error_code` | `INT16` | Error code |
| `topic_name` | `COMPACT_STRING` | Topic name from the request |
| `topic_id` | `UUID` | Topic UUID |
| `is_internal` | `BOOLEAN` | Whether the topic is internal |
| `partitions` | `COMPACT_ARRAY` | Array of partition metadata (empty for unknown topics) |
| `topic_authorized_operations` | `INT32` | Authorized operations bitfield (use 0) |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |
