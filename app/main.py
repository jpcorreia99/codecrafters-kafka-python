import asyncio
import socket
import struct
from dataclasses import dataclass

EMPTY_TAG_BUFFER = b"\x00"


@dataclass
class RequestHeader:
    request_api_key: int  # int16 2 bytes
    request_api_version: int  # int16 2 bytes
    correlation_id: int  # int32 4 bytes
    remaining: bytes


@dataclass
class RequestBody:
    data: bytes  # raw body until you parse its fields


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


@dataclass
class ApiVersionsResponse:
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
class Response:
    correlation_id: int  # int32, 4 bytes
    body: ApiVersionsResponse

    def encode(self) -> bytes:
        payload = (
            self.correlation_id.to_bytes(4, "big", signed=True) + self.body.encode()
        )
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

    print("correlation id is ", request.header.correlation_id)

    request_api_version = request.header.request_api_version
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
            api_key=18,  # api versions key,
            min_version=0,
            max_version=4,
            tag_buffer=EMPTY_TAG_BUFFER,
        )

        # DescribeTopicPartitions
        # (API key 75): min_version 0, max_version 0
        describe_topic_partitions_info = ApiVersionsResponseCompactInfo(
            api_key=75,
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

    response = Response(
        correlation_id=request.header.correlation_id, body=api_versions_response
    )

    return response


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


# def read_request(sock: socket.socket) -> Request:
async def read_request(reader: asyncio.StreamReader) -> Request:
    # header first contains 4 bytes regarding the message byte size
    # (size,) = struct.unpack("!i", recv_exact(sock, 4))
    (size,) = struct.unpack("!i", await recv_exact_async(reader, 4))

    request = await recv_exact_async(reader, size)

    (request_api_key,) = struct.unpack_from("!h", request, offset=0)
    (request_api_version,) = struct.unpack_from("!h", request, offset=2)
    (correlation_id,) = struct.unpack_from("!i", request, offset=4)

    remaining = request[8:]

    header = RequestHeader(
        request_api_key=request_api_key,
        request_api_version=request_api_version,
        correlation_id=correlation_id,
        remaining=remaining,
    )

    return Request(
        message_size=size,
        header=header,
        body=RequestBody(data=b""),
    )


if __name__ == "__main__":
    asyncio.run(main())
