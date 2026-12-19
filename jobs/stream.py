"""spark-submit entry point for the Bronze/Silver streaming job."""

import sys

from commercepulse.streaming.job import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
