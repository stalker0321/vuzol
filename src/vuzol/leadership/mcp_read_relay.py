"""Stdio end of the lead read tools, run by the CLI inside its sandbox.

Copied next to the socket and mounted read-only. It only moves bytes between the CLI
and the executor's MCP server, so the sandbox needs no Vuzol code, database access or
credentials. Standard library only.
"""

import os
import socket
import sys
import threading

SOCKET_NAME = "lead.sock"


def _forward_stdin(connection: socket.socket) -> None:
    while chunk := os.read(sys.stdin.fileno(), 65536):
        connection.sendall(chunk)
    connection.shutdown(socket.SHUT_WR)


def main() -> None:
    directory = os.path.dirname(os.path.abspath(__file__))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.connect(os.path.join(directory, SOCKET_NAME))
        threading.Thread(target=_forward_stdin, args=(connection,), daemon=True).start()
        while chunk := connection.recv(65536):
            sys.stdout.buffer.write(chunk)
            sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
