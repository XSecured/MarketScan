"""Entry point. RUN_MODE=full_scan|price_check. DRY_RUN=true prints the scan instead of sending it."""
import asyncio
import os

from scanner.bot import main

if __name__ == "__main__":
    if os.name == "nt":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
