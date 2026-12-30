FROM debian:12 as build

RUN apt update
RUN apt install -y openssl git make clang build-essential libssl-dev libjemalloc-dev libgoogle-perftools-dev

WORKDIR /opt
# The image has no .git: pass the commit in, e.g.
#   docker build --build-arg PROXY_GIT_SHA1=$(git rev-parse --short=8 HEAD) .
ARG PROXY_GIT_SHA1=00000000
ARG PROXY_GIT_DIRTY=0
ARG MALLOC_LIB=libc
COPY src ./src
COPY tools/mkreleasehdr.sh ./tools/
COPY Makefile .
COPY proxy.conf .
ARG MALLOC_LIB=libc
# Plaintext by default; --build-arg BUILD_TLS=yes for an image that uses TLS
# on both sides (it then needs tls-cert-file / tls-key-file in its config).
ARG BUILD_TLS=no
RUN make BUILD_TLS=$BUILD_TLS MALLOC_LIB=$MALLOC_LIB

FROM debian:12
RUN apt update 
RUN apt install -y openssl
COPY --from=build /opt/valkey-proxy /usr/local/bin/valkey-proxy
CMD [ "valkey-proxy" ]
