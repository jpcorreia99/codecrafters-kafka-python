# content
A Kafka message consists of three parts:

- message_size
- Header
- Body

## message_size
The message_size field is a 32-bit signed integer that specifies the size of the header and body in bytes.

All integers in the Kafka protocol are in big-endian byte order. For example, a message_size of 2 looks like this:

00 00 00 02  // message_size: 2

# Headers

# Header v0
Response header v0 contains a single field: *correlation_id*. This field lets clients match responses to their original requests.
**Also a 32 bit integer**