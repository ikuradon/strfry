# Poor man's profiler for the strfry container (docker may be rootless, so perf_event_open is not available).
# Run from a sibling container: --pid=container:<strfry> --cap-add SYS_PTRACE -v <strfry image's /app>:...
FROM node:24-slim
RUN apt-get update && apt-get install -y --no-install-recommends gdb procps && rm -rf /var/lib/apt/lists/*
COPY pmp.sh /pmp.sh
ENTRYPOINT ["/bin/bash", "/pmp.sh"]
