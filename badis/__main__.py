import click
import logging
import socket
import threading

LOGGER = logging.getLogger(__name__)

def recvline(conn:socket.socket):
    data = bytearray()
    while True:
        res = conn.recv(1)
        if not res:
            raise EOFError
        data.extend(res)
        if res == "\n".encode(encoding="utf-8"):
            break
    return bytes(data)


class Store:
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.threads:set[threading.Thread] = set()

        self.dict_lock = threading.Lock()
        self.dict = {}

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind((self.host, self.port))
            sock.listen()
            LOGGER.info("Listening on %s, %s", host, port)
            while True:
                to_remove = set()
                for t in self.threads:
                    t.join(timeout=0)
                    if t.is_alive:
                        to_remove.add(t)
                self.threads -= to_remove

                conn, info = sock.accept()
                tcp_thread = threading.Thread(target=self.handle_tcp, args=(conn, info))
                tcp_thread.start()
                self.threads.add(tcp_thread)

    def handle_tcp(self, conn:socket.socket, info):
        LOGGER.info("connected to TCP %s", info)
        with conn:
            while True:
                try:
                    line = recvline(conn).decode(encoding="utf-8")
                    writeValue = self.handle_line(line)
                    conn.send(writeValue.encode(encoding="utf-8"))
                except ValueError as e:
                    LOGGER.error("malformed input", info, e)
                except EOFError as e:
                    LOGGER.info("disconnected from %s, %s", info, e)
                    return
                

    def handle_line(self, line) -> str:
        line = line.rstrip()
        arr = line.split(" ")
        match arr[0].lower():
            case "get":
                if len(arr) != 2:
                    raise ValueError

                try:
                    self.dict_lock.acquire()
                    res = self.dict[arr[1]]
                    LOGGER.info("GET, %s", self.dict)
                except KeyError:
                    return "Not Found"
                finally:
                    self.dict_lock.release()
                return res

            case "set":
                if len(arr) != 3:
                    raise ValueError
                self.dict_lock.acquire()
                self.dict[arr[1]] = arr[2]
                ret = self.dict[arr[1]]
                LOGGER.info("SET, %s", self.dict)
                self.dict_lock.release()
                return ret

            case _:
                return "Error"


@click.command()
@click.option(
    "--host",
    required=True,
    default="localhost",
    help="The IP address or domain name the server should bind to."
)
@click.option(
    "--port",
    required=True,
    type=int,
    default=20001,
    help="The port number the server should listen on."
)
@click.option(
    "--loglevel",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=False),
    default="INFO",
    show_default=True,
    help="Set the logging level."
)
def main(host, port, loglevel):
    formatter = logging.Formatter(
        f"Manager:{port} [%(levelname)s] %(message)s"
    )
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    root_logger.setLevel(loglevel.upper())

    Store(host, port)



if __name__ == "__main__":
    main()
