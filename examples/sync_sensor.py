#!/usr/bin/env python3
"""Read a distance sensor using the synchronous API without moving motors."""

import argparse

from motoloom import SyncSession

from common import add_hub_options, select_hub_settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    parser.add_argument("--port", required=True, help="Distance sensor port, e.g. C")
    args = parser.parse_args()

    with SyncSession() as session:
        device, layout, confirmed = select_hub_settings(session.discover(), args)
        with session.hub(device, makerzoid_layout=layout,
                         confirm_circuit_cube=confirmed) as hub:
            print("Waiting up to 10 seconds for a distance reading.")
            reading = hub.wait_for_reading(args.port, "distance", timeout=10)
            print(f"{reading.port}: distance={reading.value}")


if __name__ == "__main__":
    main()
