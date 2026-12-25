import socket  # noqa: F401


def main():
    # You can use print statements as follows for debugging,
    # they'll be visible when running tests.
    print("Logs from your program will appear here!")

    server = socket.create_server(("localhost", 9092), reuse_port=True)
    sock, _ = server.accept()  # wait for client

    sock.sendall((0).to_bytes(4, "big", signed=True))
    sock.sendall((7).to_bytes(4, "big", signed=True))
    # equivalent to sock.sendall(struct.pack("!ii", 0, 7))
    # ! means big-endian and i is a signed 4-byte int:


if __name__ == "__main__":
    main()
