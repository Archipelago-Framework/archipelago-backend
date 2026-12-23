FROM ghcr.io/astral-sh/uv:0.11.32-python3.12-trixie-slim AS build

# true compiles archipelago's optional Rust kernels into the image
ARG BUILD_KERNELS=false

RUN case "$BUILD_KERNELS" in true|false) ;; *) echo "BUILD_KERNELS must be true or false, not '$BUILD_KERNELS'" >&2; exit 1 ;; esac

RUN apt-get update && apt-get install -y --no-install-recommends git $([ "$BUILD_KERNELS" = "true" ] && echo gcc libc6-dev curl ca-certificates) && rm -rf /var/lib/apt/lists/*
RUN if [ "$BUILD_KERNELS" = "true" ]; then curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal; fi

WORKDIR /srv

ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH="/root/.cargo/bin:$PATH"

COPY pyproject.toml uv.lock ./

RUN uv sync --locked --no-dev $([ "$BUILD_KERNELS" = "true" ] && echo --extra kernels)

FROM ghcr.io/astral-sh/uv:0.11.32-python3.12-trixie-slim

WORKDIR /srv

ENV PYTHONUNBUFFERED=1 PATH="/srv/.venv/bin:$PATH"

COPY --from=build /srv/.venv ./.venv
COPY app ./app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
