from __future__ import annotations

import os

import uvicorn

from file_server_api import app


ENV_HOST = "FILESERVER_HOST"   # default: 0.0.0.0
ENV_PORT = "FILESERVER_PORT"   # default: 8081


def main() -> None:
    host = os.environ.get(ENV_HOST, "0.0.0.0")
    port = int(os.environ.get(ENV_PORT, "8081"))

    uvicorn.run(
        app,
        host=host,
        port=port,
        reload=False,
        access_log=True,
    )


if __name__ == "__main__":
    main()
