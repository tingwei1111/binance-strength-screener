ARG PYTHON_IMAGE=python:3.12.15-slim-bookworm
ARG RUST_IMAGE=rust:1.99.1-slim-bookworm

FROM ${RUST_IMAGE} AS rust-toolchain

FROM ${PYTHON_IMAGE} AS native-builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    CARGO_HOME=/usr/local/cargo \
    RUSTUP_HOME=/usr/local/rustup \
    PATH=/usr/local/cargo/bin:${PATH}

COPY --from=rust-toolchain /usr/local/cargo /usr/local/cargo
COPY --from=rust-toolchain /usr/local/rustup /usr/local/rustup

RUN apt-get update \
    && apt-get install --no-install-recommends -y build-essential pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY rust/strategy_core ./rust/strategy_core
COPY strategy_core.py pipeline_utils.py strategy_policy.py ./
COPY scripts/build_rust_core.py ./scripts/build_rust_core.py
RUN python scripts/build_rust_core.py

FROM ${PYTHON_IMAGE} AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Taipei \
    STRATEGY_CORE_BACKEND=rust

RUN apt-get update \
    && apt-get install --no-install-recommends -y curl tzdata ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./
COPY --from=native-builder /app/native ./native

RUN mkdir -p /app/data \
    && python -c "import strategy_core; assert strategy_core.call('margin_safety', entry_price=100.0, initial_stop=90.0)['liquidation_safe']"

CMD ["python", "scheduler.py"]

