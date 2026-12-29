import uvicorn

uvicorn.run(
    "demo.server:app",
    host="127.0.0.1",
    port=8080,
    log_level="warning",
    timeout_graceful_shutdown=1,
)
