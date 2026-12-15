#!/bin/sh
set -eu
mkdir -p bin
for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64; do
    os=${target%/*}
    arch=${target#*/}
    ext=
    if [ "$os" = windows ]; then ext=.exe; fi
    CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -buildvcs=false -trimpath -ldflags='-s -w' -o bin/drivepair-$os-$arch$ext .
done
sha256sum bin/* > SHA256SUMS
