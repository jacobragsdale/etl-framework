"""`python -m etl_framework`, the same as the `etl` command, for where a console script's shim is blocked or missing,
such as a locked-down Windows desktop."""

import sys

from etl_framework.cli import main

if __name__ == "__main__":
    sys.exit(main())
