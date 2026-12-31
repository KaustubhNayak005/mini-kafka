# Build stage: has the compiler, is thrown away afterwards.
FROM ubuntu:24.04 AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake g++ ninja-build \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /source
COPY CMakeLists.txt ./
COPY src ./src
COPY client ./client
COPY cli ./cli

RUN cmake -S . -B /build -G Ninja \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_EXE_LINKER_FLAGS="-static-libstdc++ -static-libgcc" \
      -DMK_BUILD_TESTS=OFF \
      -DMK_BUILD_BENCH=OFF \
 && cmake --build /build --target minikafka-server minikafka \
 && mkdir /out \
 && cp /build/minikafka-server /build/minikafka /out/ \
 && strip /out/*

# Final image: the two programs and nothing to build with.
FROM ubuntu:24.04
RUN useradd --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin minikafka \
 && install -d -o minikafka -g minikafka /data
COPY --from=build /out/ /usr/local/bin/

USER minikafka
VOLUME /data
EXPOSE 9092

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 CMD ["minikafka", "ping"]

# The exec form makes the server process number 1, so that `docker stop` (a
# SIGTERM) reaches it and it can shut down properly. Extra options can be added
# after the image name, for example: docker run mini-kafka --fsync interval
ENTRYPOINT ["minikafka-server", "--data-dir", "/data", "--host", "0.0.0.0"]
