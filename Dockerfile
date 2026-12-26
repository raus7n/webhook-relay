FROM python:3.13-slim
RUN pip install --no-cache-dir "uv>=0.9,<1"
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH"
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY relay ./relay
COPY examples ./examples
RUN useradd --no-create-home relay
USER relay
ENTRYPOINT ["python", "-m", "relay"]
CMD ["api", "--host", "0.0.0.0"]
