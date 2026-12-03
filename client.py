import json
import socket


SERVER_ADDRESS = "192.168.0.107"
SERVER_PORT = 10001
BUFFER_SIZE = 65507
SOCKET_TIMEOUT = 5


def send_request(request):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client_socket:
        client_socket.settimeout(SOCKET_TIMEOUT)
        client_socket.sendto(
            json.dumps(request).encode("utf-8"),
            (SERVER_ADDRESS, SERVER_PORT),
        )
        data, _ = client_socket.recvfrom(BUFFER_SIZE)
    return json.loads(data.decode("utf-8"))


def main():
    from task_board_ui import launch

    launch(send_request)


if __name__ == "__main__":
    main()
