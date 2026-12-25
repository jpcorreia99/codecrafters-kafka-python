import socket
import struct


def main() -> None:
    # You can use print statements as follows for debugging,
    # they'll be visible when running tests.
    print("Logs from your program will appear here!")

    server = socket.create_server(("localhost", 9092), reuse_port=True)
    sock, _ = server.accept()  # wait for client

    correlation_id = read_message(sock)
    print("correlation id is ", correlation_id)
    sock.sendall((0).to_bytes(4, "big", signed=True))
    sock.sendall((correlation_id).to_bytes(4, "big", signed=True))
    # equivalent to sock.sendall(struct.pack("!ii", 0, 7))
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


def read_message(sock: socket.socket) -> int:
    # header first contains 4 bytes regarding the message byte size
    (size,) = struct.unpack("!i", recv_exact(sock, 4))
    request = recv_exact(sock, size)
    # read 4 bytes from offset
    (correlation_id,) = struct.unpack_from("!i", request, offset=4)
    return correlation_id


if __name__ == "__main__":
    main()
