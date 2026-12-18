FROM docker.io/library/rust:1.100.1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY packages ./packages
COPY apps ./apps
ARG DB3_BUILD_JOBS=2
RUN cargo build --locked --release --jobs "$DB3_BUILD_JOBS" -p db3-demo

FROM docker.io/library/debian:bookworm-slim
RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates \
	&& rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/target/release/db3-demo /app/db3-demo
COPY db3 ./db3
RUN install -d -o 1000 -g 1000 /app/var
USER 1000:1000
ENV HOST=0.0.0.0 PORT=3000 DB3_DEMO_DATA_ROOT=/app/var
EXPOSE 3000
ENTRYPOINT ["/app/db3-demo"]
CMD ["--web"]
