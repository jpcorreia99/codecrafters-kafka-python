import socket
import struct
from dataclasses import dataclass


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
    header_size: int
    header: RequestHeader
    body: RequestBody


def main() -> None:
    # You can use print statements as follows for debugging,
    # they'll be visible when running tests.
    print("Logs from your program will appear here!")

    server = socket.create_server(("localhost", 9092), reuse_port=True)
    sock, _ = server.accept()  # wait for client

    request = read_request(sock)

    print("correlation id is ", request.header.correlation_id)

    # Response payload is the 4-byte correlation ID plus 2-byte error code.
    sock.sendall((6).to_bytes(4, "big", signed=True))
    sock.sendall((request.header.correlation_id).to_bytes(4, "big", signed=True))
    sock.sendall((35).to_bytes(2, "big", signed=True))
    # equivalent to sock.sendall(struct.pack("!i", X))
    # ! means big-endian and i is a signed 4-byte int:


# python;'s socket does not have a method to receive n bytes
def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()

    while len(chunks) < size:
        chunk = sock.recv(size - len(chunks))
        if not chunk:
            raise ConnectionError("Client closed the connection")
        chunks.extend(chunk)

    return bytes(chunks)


def read_request(sock: socket.socket) -> Request:
    # header first contains 4 bytes regarding the message byte size
    (size,) = struct.unpack("!i", recv_exact(sock, 4))

    request = recv_exact(sock, size)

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
        header_size=size,
        header=header,
        body=RequestBody(data=b""),
    )


if __name__ == "__main__":
    main()
