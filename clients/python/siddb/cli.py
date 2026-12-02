import argparse
import json
import shlex
import sys

from .client import SidDB, SidDBError

COMMANDS = ["USE", "SET", "PUT", "GET", "DEL", "DELETE", "SCAN", "PING", "HELP", "EXIT", "QUIT"]


def _setup_completion():
    try:
        import readline

        def completer(text, state):
            options = [c for c in COMMANDS if c.startswith(text.upper())]
            return options[state] if state < len(options) else None

        readline.set_completer(completer)
        readline.parse_and_bind("tab: complete")
    except Exception:
        pass


def main(argv=None):
    parser = argparse.ArgumentParser(prog="siddb-cli", description="Interactive CLI for SidDB")
    parser.add_argument("--uri", default=None, help="Connection URI (siddb://[token@]host:port[/ns])")
    parser.add_argument("-H", "--host", default="127.0.0.1")
    parser.add_argument("-p", "--port", type=int, default=9090)
    parser.add_argument("-t", "--token", default="")
    parser.add_argument("-n", "--namespace", default="default")
    args = parser.parse_args(argv)

    uri = args.uri
    if not uri:
        auth = f"{args.token}@" if args.token else ""
        uri = f"siddb://{auth}{args.host}:{args.port}/{args.namespace}"

    try:
        db = SidDB.connect(uri)
    except Exception as e:
        print(f"Error connecting to SidDB: {e}", file=sys.stderr)
        sys.exit(1)

    _setup_completion()
    print(f"Connected to SidDB ({db.host}:{db.port}, ns={db.namespace}). Type HELP or EXIT.")

    try:
        while True:
            try:
                line = input(f"siddb[{db.namespace}]> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            try:
                parts = shlex.split(line)
            except ValueError as e:
                print(f"Parse error: {e}")
                continue

            cmd = parts[0].upper()
            try:
                if cmd in ("EXIT", "QUIT"):
                    break
                elif cmd == "HELP":
                    print("Commands: USE <ns>, SET <k> <v>, GET <k>, DEL <k>, SCAN [prefix], PING, EXIT")
                elif cmd == "PING":
                    print("PONG" if db.ping() else "ERR")
                elif cmd == "USE" and len(parts) >= 2:
                    db.use(parts[1])
                    print(f"OK (ns={db.namespace})")
                elif cmd in ("SET", "PUT") and len(parts) >= 3:
                    db.put(parts[1], " ".join(parts[2:]))
                    print("OK")
                elif cmd == "GET" and len(parts) >= 2:
                    val = db.get(parts[1])
                    if val is None:
                        print("(nil)")
                    elif isinstance(val, (dict, list)):
                        print(json.dumps(val, indent=2))
                    else:
                        print(val)
                elif cmd in ("DEL", "DELETE") and len(parts) >= 2:
                    db.delete(parts[1])
                    print("OK")
                elif cmd == "SCAN":
                    prefix = parts[1] if len(parts) >= 2 else ""
                    entries = db.scan(prefix)
                    for k, v in entries.items():
                        print(f"{k} => {v}")
                    print(f"({len(entries)} keys)")
                else:
                    print("Unknown command or missing arguments. Type HELP.")
            except SidDBError as e:
                print(f"Error: {e}")
    finally:
        db.close()


if __name__ == "__main__":
    main()
