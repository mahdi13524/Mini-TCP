"""Run this in the first VS Code terminal."""
import os
import argparse
import ipaddress
from pathlib import Path
from minitcp.server import Receiver
from minitcp.wire import HOST, PORT, MSS, MASK, checked_number


def main():
    parser=argparse.ArgumentParser(description='Mini-TCP receiver (loopback by default)')
    parser.add_argument('--bind',default=HOST,help='Explicit local IPv4 bind address for trusted LAN use')
    args=parser.parse_args()
    try:
        bind=str(ipaddress.IPv4Address(args.bind))
        port = int(os.environ.get("MINITCP_PORT", PORT))
        capacity = int(os.environ.get("MINITCP_BUFFER_BYTES", 64000))
        if not MSS <= capacity <= MASK or not 1 <= port <= 65535:
            raise ValueError("invalid port or receive capacity")
        receiver = Receiver((bind, port), Path.cwd(), capacity,
                            checked_number(os.environ.get("MINITCP_READ_MS", 0)),
                            log=lambda line: print(line, flush=True))
    except (OSError, ValueError) as exc:
        print(f"Receiver could not start: {exc}")
        return 1
    try:
        receiver.run()
    except KeyboardInterrupt:
        print("\nReceiver closed.")
    finally:
        receiver.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
