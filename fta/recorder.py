"""Legacy forwarder: use python -m fta_data.recorder / fta-recorder."""
from fta_data.recorder import main


def run_forever(*_a, **_k):
    main()


if __name__ == "__main__":
    main()
