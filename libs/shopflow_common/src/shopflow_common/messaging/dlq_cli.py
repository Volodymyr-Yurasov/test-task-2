"""DLQ command line tool.

    python -m shopflow_common.messaging.dlq_cli {list,show,replay,purge} --service X
        [--id MESSAGE_ID | --all] [--amqp-url URL]

The AMQP URL defaults to the AMQP_URL environment variable (service settings).
"""

import argparse
import asyncio
import json
import sys

from shopflow_common.config import BaseServiceSettings
from shopflow_common.messaging import dlq


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m shopflow_common.messaging.dlq_cli")
    p.add_argument("command", choices=["list", "show", "replay", "purge"])
    p.add_argument("--service", required=True, help="service whose <service>.dlq to use")
    target = p.add_mutually_exclusive_group()
    target.add_argument("--id", dest="message_id", help="message id")
    target.add_argument("--all", action="store_true", help="every message in the DLQ")
    p.add_argument("--amqp-url", default=None, help="defaults to AMQP_URL")
    return p


def _print(data: object) -> None:
    print(json.dumps(data, indent=2, default=str))


async def amain(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    url = args.amqp_url or BaseServiceSettings().amqp_url
    if not url:
        parser.error("no AMQP URL: pass --amqp-url or set AMQP_URL")
    if args.command == "show" and not args.message_id:
        parser.error("show needs --id")
    if args.command in ("replay", "purge") and not (args.message_id or args.all):
        parser.error(f"{args.command} needs --id or --all")
    target: str | None = None if args.all else args.message_id

    if args.command == "list":
        _print([m.to_dict() for m in await dlq.list_messages(url, args.service)])
        return 0
    if args.command == "show":
        m = await dlq.get_message(url, args.service, args.message_id)
        if m is None:
            print(f"message {args.message_id} not in {args.service}.dlq", file=sys.stderr)
            return 1
        _print(m.to_dict())
        return 0
    if args.command == "replay":
        n = await dlq.replay(url, args.service, target)
        _print({"replayed": n})
    else:
        n = await dlq.purge(url, args.service, target)
        _print({"purged": n})
    return 0 if n or target is None else 1


def main() -> None:
    raise SystemExit(asyncio.run(amain()))


if __name__ == "__main__":
    main()
