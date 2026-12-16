# Linux builder for the glibc 2.35 release floor. Build for linux/amd64.
FROM mirror.gcr.io/library/ubuntu@sha256:0a9887931b0e38af2e3487ed39e29436b0535c4f3f52e57745baaf79d1898956
RUN apt-get -o Acquire::By-Hash=force -o Acquire::Retries=3 -o APT::Update::Error-Mode=any update \
 && DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 install -y --no-install-recommends \
    git curl ca-certificates build-essential pkg-config perl file \
    capnproto libunwind-dev \
 && test "$(getconf GNU_LIBC_VERSION)" = 'glibc 2.35' \
 && rm -rf /var/lib/apt/lists/*
