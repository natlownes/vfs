#!/usr/bin/env bash -eux

image=vfs
container_mount_path=/go/src/github.com/natlownes/vfs
root="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"

printf "building image...${image}\n"
docker build -t ${image} ${root}
printf "done\n"

for i in "$@"
do
  case $i in
    "shell")
      docker run -ti --rm \
        -w ${container_mount_path} \
        -v ${root}:${container_mount_path} \
        -v vfs-gomod:/go/pkg/mod \
        ${image} \
        bash
    ;;
    "tidy")
      docker run --rm \
        -w ${container_mount_path} \
        -v ${root}:${container_mount_path} \
        -v vfs-gomod:/go/pkg/mod \
        ${image} \
        go mod tidy
      exit 0
    ;;
    "test")
      shift
      docker run --rm \
        -w ${container_mount_path} \
        -v ${root}:${container_mount_path} \
        -v vfs-gomod:/go/pkg/mod \
        -e GOFLAGS=-mod=mod \
        ${image} \
        go test -race ./... "$@"
      exit 0
    ;;
    *)
      printf "\n\n"
      printf "usage: bash run.sh <command>\n"
      printf "valid commands are: shell, tidy, test\n"
      printf "\n\n"
      exit 1
    ;;
  esac
done
