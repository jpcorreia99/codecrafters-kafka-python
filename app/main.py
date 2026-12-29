import asyncio
import socket
import struct
from dataclasses import dataclass
from typing import Protocol

EMPTY_TAG_BUFFER = b"\x00"
API_VERSIONS_API_KEY = 18
DESCRIBE_TOPICS_PARTITION_KEY = 75


@dataclass
class RequestHeader:
    request_api_key: int  # int16 2 bytes
    request_api_version: int  # int16 2 bytes
    correlation_id: int  # int32 4 bytes
    client_id: str | None
    tag_buffer: bytes


@dataclass
class ApiVersionsRequestBody:
    client_software_name: str | None
    client_software_version: str | None
    tag_buffer: bytes


@dataclass
class DescribeTopicPartitionsCursor:
    topic_name: str
    partition_index: int
    tag_buffer: bytes

    def encode(self) -> bytes:
        topic_name_bytes = self.topic_name.encode("utf-8")
        return (
            encode_unsigned_varint(len(topic_name_bytes) + 1)
            + topic_name_bytes
            + self.partition_index.to_bytes(4, "big", signed=True)
            + self.tag_buffer
        )


@dataclass
class DescribeTopicPartitionsTopic:
    name: str
    tag_buffer: bytes


@dataclass
class DescribeTopicPartitionsRequestBody:
    topics: list[DescribeTopicPartitionsTopic]
    response_partition_limit: int
    cursor: DescribeTopicPartitionsCursor | None
    tag_buffer: bytes


type RequestBody = ApiVersionsRequestBody | DescribeTopicPartitionsRequestBody


@dataclass
class Request:
    message_size: int
    header: RequestHeader
    body: RequestBody


@dataclass
class ApiVersionsResponseCompactInfo:
    api_key: int  # int16, 2 bytes
    min_version: int  # int16, 2 bytes
    max_version: int  # int16, 2 bytes
    tag_buffer: bytes

    def encode(self) -> bytes:
        return (
            self.api_key.to_bytes(2, "big", signed=True)
            + self.min_version.to_bytes(2, "big", signed=True)
            + self.max_version.to_bytes(2, "big", signed=True)
            + self.tag_buffer
        )


class EncodableResponse(Protocol):
    def encode(self) -> bytes: ...


@dataclass
class ApiVersionsResponse(EncodableResponse):
    error_code: int  # int16, 2 bytes
    api_keys: list[ApiVersionsResponseCompactInfo]
    throttle_time_ms: int  # int32, 4 bytes
    tag_buffer: bytes

    def encode(self) -> bytes:
        encoded_api_keys = b"".join(api_key.encode() for api_key in self.api_keys)
        compact_array_length = encode_unsigned_varint(len(self.api_keys) + 1)

        return (
            self.error_code.to_bytes(2, "big", signed=True)
            + compact_array_length
            + encoded_api_keys
            + self.throttle_time_ms.to_bytes(4, "big", signed=True)
            + self.tag_buffer
        )


@dataclass
class DescribeTopicsPartitionsResponse(EncodableResponse):
    throttle_time_ms: int  # int32, 4 bytes
    topics: list[DescribeTopicPartitionsResponseTopic]
    next_cursor: DescribeTopicPartitionsCursor | None
    tag_buffer: bytes

    def encode(self) -> bytes:
        encoded_topics = b"".join(topic.encode() for topic in self.topics)
        compact_array_length = encode_unsigned_varint(len(self.topics) + 1)
        if self.next_cursor is None:
            encoded_next_cursor = b"\xff"
        else:
            encoded_next_cursor = b"\x01" + self.next_cursor.encode()

        return (
            self.throttle_time_ms.to_bytes(4, "big", signed=True)
            + compact_array_length
            + encoded_topics
            + encoded_next_cursor
            + self.tag_buffer
        )


@dataclass
class DescribeTopicPartitionsResponseTopic(EncodableResponse):
    error_code: int  # int16, 2 bytes
    name: str | None
    topic_id: bytes  # UUID, 16 bytes
    is_internal: bool
    partitions: list[EncodableResponse]
    topic_authorized_operations: int  # int32, 4 bytes
    tag_buffer: bytes

    def encode(self) -> bytes:
        if self.name is None:
            encoded_name = b"\x00"
        else:
            name_bytes = self.name.encode("utf-8")
            encoded_name = encode_unsigned_varint(len(name_bytes) + 1) + name_bytes

        encoded_partitions = b"".join(
            partition.encode() for partition in self.partitions
        )
        compact_partition_count = encode_unsigned_varint(len(self.partitions) + 1)
        encoded_internal = b"\x01" if self.is_internal else b"\x00"

        return (
            self.error_code.to_bytes(2, "big", signed=True)
            + encoded_name
            + self.topic_id
            + encoded_internal
            + compact_partition_count
            + encoded_partitions
            + self.topic_authorized_operations.to_bytes(4, "big", signed=True)
            + self.tag_buffer
        )


@dataclass
class ResponseHeaderV0(EncodableResponse):
    correlation_id: int  # int32, 4 bytes

    def encode(self) -> bytes:
        return self.correlation_id.to_bytes(4, "big", signed=True)


@dataclass
class ResponseHeaderV1(EncodableResponse):
    correlation_id: int  # int32, 4 bytes
    tag_buffer: bytes  # tagged fields encoding?

    def encode(self) -> bytes:
        return self.correlation_id.to_bytes(4, "big", signed=True) + self.tag_buffer


@dataclass
class Response:
    header: EncodableResponse
    body: EncodableResponse

    def encode(self) -> bytes:
        payload = self.header.encode() + self.body.encode()
        return len(payload).to_bytes(4, "big", signed=True) + payload


# varint -> variable lenght integer
def encode_unsigned_varint(value: int) -> bytes:
    encoded = bytearray()
    while value >= 0x80:
        encoded.append((value & 0x7F) | 0x80)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


async def main() -> None:
    # You can use print statements as follows for debugging,
    # they'll be visible when running tests.
    print("Logs from your program will appear here!")

    server = await asyncio.start_server(handle, "localhost", 9092)
    await server.serve_forever()

    # server = socket.create_server(("localhost", 9092), reuse_port=True)
    # sock, _ = server.accept()  # wait for client


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while True:
            request = await read_request(reader)
            response = handle_request(request)

            writer.write(response.encode())
            await writer.drain()
            # sock.sendall((35).to_bytes(4, "big", signed=True))
            # equivalent to sock.sendall(struct.pack("!i", X))
            # h is 2 bytes
            # ! means big-endian and i is a signed 4-byte int:
    except asyncio.IncompleteReadError, ConnectionError:
        pass
    finally:
        writer.close()
        await writer.wait_closed()


def handle_request(request: Request) -> Response:
    match request.body:
        case ApiVersionsRequestBody() as body:
            return handle_api_versions_request(request.header, body)
        case DescribeTopicPartitionsRequestBody() as body:
            return handle_describe_versions_request(request.header, body)
        case _:
            raise NotImplementedError("No handling")


def handle_api_versions_request(
    header: RequestHeader, body: ApiVersionsRequestBody
) -> Response:
    request_api_version = header.request_api_version
    if request_api_version < 0 or request_api_version > 4:
        api_versions_response = ApiVersionsResponse(
            error_code=35,
            api_keys=[],
            throttle_time_ms=0,
            tag_buffer=EMPTY_TAG_BUFFER,
        )
    else:
        # api versions endpoint itself
        api_versions_info = ApiVersionsResponseCompactInfo(
            api_key=API_VERSIONS_API_KEY,  # api versions key,
            min_version=0,
            max_version=4,
            tag_buffer=EMPTY_TAG_BUFFER,
        )

        # DescribeTopicPartitions
        # (API key 75): min_version 0, max_version 0
        describe_topic_partitions_info = ApiVersionsResponseCompactInfo(
            api_key=DESCRIBE_TOPICS_PARTITION_KEY,
            min_version=0,
            max_version=0,
            tag_buffer=EMPTY_TAG_BUFFER,
        )

        api_versions_response = ApiVersionsResponse(
            error_code=0,
            api_keys=[api_versions_info, describe_topic_partitions_info],
            throttle_time_ms=0,
            tag_buffer=EMPTY_TAG_BUFFER,
        )

    response_header = ResponseHeaderV0(header.correlation_id)
    return Response(header=response_header, body=api_versions_response)


def handle_describe_versions_request(
    header: RequestHeader, body: DescribeTopicPartitionsRequestBody
) -> Response:
    if header.request_api_version != 0:
        raise ValueError(
            "DescribeTopicPartitions version 0 is the only supported version"
        )

    response_body = DescribeTopicsPartitionsResponse(
        throttle_time_ms=0,
        topics=[
            DescribeTopicPartitionsResponseTopic(
                error_code=3,
                name=topic.name,
                topic_id=b"\x00" * 16,
                is_internal=False,
                partitions=[],
                topic_authorized_operations=0,
                tag_buffer=EMPTY_TAG_BUFFER,
            )
            for topic in body.topics
        ],
        next_cursor=None,
        tag_buffer=EMPTY_TAG_BUFFER,
    )

    response_header = ResponseHeaderV1(
        correlation_id=header.correlation_id,
        tag_buffer=EMPTY_TAG_BUFFER,
    )
    return Response(header=response_header, body=response_body)


# python;'s socket does not have a method to receive n bytes
def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()

    while len(chunks) < size:
        chunk = sock.recv(size - len(chunks))
        if not chunk:
            raise ConnectionError("Client closed the connection")
        chunks.extend(chunk)

    return bytes(chunks)


async def recv_exact_async(reader: asyncio.StreamReader, size: int) -> bytes:
    return await reader.readexactly(size)


class ByteReader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.offset = 0

    def read(self, size: int) -> bytes:
        if size < 0 or self.offset + size > len(self.data):
            raise ValueError("Request ended before all fields could be read")
        result = self.data[self.offset : self.offset + size]
        self.offset += size
        return result

    def read_int8(self) -> int:
        return struct.unpack("!b", self.read(1))[0]

    def read_int16(self) -> int:
        return struct.unpack("!h", self.read(2))[0]

    def read_int32(self) -> int:
        return struct.unpack("!i", self.read(4))[0]

    def read_unsigned_varint(self) -> int:
        value = 0
        shift = 0
        while True:
            byte = self.read(1)[0]
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                return value
            shift += 7
            if shift >= 35:
                raise ValueError("Unsigned varint is too large")

    def read_compact_string(self) -> str:
        encoded_length = self.read_unsigned_varint()
        if encoded_length == 0:
            raise ValueError("Compact string cannot be null")
        return self.read(encoded_length - 1).decode("utf-8")

    def read_nullable_string(self) -> str | None:
        length = self.read_int16()
        if length == -1:
            return None
        if length < -1:
            raise ValueError("Invalid nullable string length")
        return self.read(length).decode("utf-8")

    def read_tag_buffer(self) -> bytes:
        start = self.offset
        tag_count = self.read_unsigned_varint()
        for _ in range(tag_count):
            self.read_unsigned_varint()  # tag ID
            tag_size = self.read_unsigned_varint()
            self.read(tag_size)
        return self.data[start : self.offset]

    def ensure_finished(self) -> None:
        if self.offset != len(self.data):
            raise ValueError(
                f"Request has {len(self.data) - self.offset} trailing bytes"
            )


async def read_request(stream: asyncio.StreamReader) -> Request:
    (message_size,) = struct.unpack("!i", await stream.readexactly(4))
    if message_size < 8:
        raise ValueError("Kafka request frame is too short for its fixed header")

    reader = ByteReader(await stream.readexactly(message_size))
    request_api_key = reader.read_int16()
    request_api_version = reader.read_int16()
    correlation_id = reader.read_int32()

    if request_api_key == API_VERSIONS_API_KEY:
        # ApiVersions uses request header v1 for versions 0-2 and v2 from v3 on.
        # For an unsupported version, use the newest schema this broker knows.
        header_version = 1 if 0 <= request_api_version <= 2 else 2
    elif request_api_key == DESCRIBE_TOPICS_PARTITION_KEY:
        header_version = 2
    else:
        raise ValueError(f"Unsupported API key: {request_api_key}")

    client_id = reader.read_nullable_string()
    header_tag_buffer = reader.read_tag_buffer() if header_version == 2 else b""
    header = RequestHeader(
        request_api_key=request_api_key,
        request_api_version=request_api_version,
        correlation_id=correlation_id,
        client_id=client_id,
        tag_buffer=header_tag_buffer,
    )

    if request_api_key == API_VERSIONS_API_KEY:
        body = ApiVersionsRequestBody(
            client_software_name=None,
            client_software_version=None,
            tag_buffer=reader.read_tag_buffer(),
        )
    else:
        body = parse_describe_topic_partitions_body(reader)

    reader.ensure_finished()
    return Request(message_size=message_size, header=header, body=body)


def parse_describe_topic_partitions_body(
    reader: ByteReader,
) -> DescribeTopicPartitionsRequestBody:
    encoded_topic_count = reader.read_unsigned_varint()
    if encoded_topic_count == 0:
        raise ValueError("Topics compact array cannot be null")

    topics = [
        DescribeTopicPartitionsTopic(
            name=reader.read_compact_string(),
            tag_buffer=reader.read_tag_buffer(),
        )
        for _ in range(encoded_topic_count - 1)
    ]

    response_partition_limit = reader.read_int32()
    cursor_present = reader.read_int8()
    if cursor_present == 0:
        cursor = None
    elif cursor_present == 1:
        cursor = DescribeTopicPartitionsCursor(
            topic_name=reader.read_compact_string(),
            partition_index=reader.read_int32(),
            tag_buffer=reader.read_tag_buffer(),
        )
    else:
        raise ValueError("Cursor presence flag must be 0 or 1")

    return DescribeTopicPartitionsRequestBody(
        topics=topics,
        response_partition_limit=response_partition_limit,
        cursor=cursor,
        tag_buffer=reader.read_tag_buffer(),
    )


if __name__ == "__main__":
    asyncio.run(main())
