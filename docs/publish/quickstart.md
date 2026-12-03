# Deploy a single-node cluster

Start from a source installation on Linux. The commands use one RootServer, one MetaServer, one ChunkServer and an existing PostgreSQL database. In the same shell, set `KYTESTORE_PREFIX` to your installation directory. [Build from source](../../README.md#build-from-source)

Provide a writable PostgreSQL database and an account that can create the RS and MS tables in its public schema. Set `KYTE_PG_PASSWORD` in the environment of the control-plane processes. The commands below share one shell and use loopback addresses. [Metastore settings](metastore.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$PATH"
export KYTE_PG_HOST=127.0.0.1 KYTE_PG_PORT=5432
export KYTE_PG_DATABASE=kytestore KYTE_PG_USER=kyte
export KYTE_RS_CLUSTER_ID=7401 KYTE_RS_ENDPOINT=127.0.0.1:9700
kytestore_rootserver schema apply
kytestore_rootserver serve --listen=127.0.0.1 --port=9700 &
```

Once RS logs `RootServer membership ready`, apply the MS schema and start MS. It discovers the cluster namespace through RS.

```sh
kytestore_metaserver schema apply --rootserver-endpoints="$KYTE_RS_ENDPOINT"
kytestore_metaserver serve --rootserver-endpoints="$KYTE_RS_ENDPOINT" --port=9800 &
```

Initialize one **new** disk image on a persistent filesystem that supports direct I/O. Set `KYTE_DISK_PARENT` to choose its parent directory. Keep the printed path for restarts.

```sh
disk=$(mktemp -d "${KYTE_DISK_PARENT:-$HOME}/kytestore-demo.XXXXXX")
echo "$disk"
export KYTE_DISK_DATA_DIR="$disk/data" KYTE_DISK_META_DIR="$disk/meta" KYTE_NODE_CONFIG_DIR="$disk/node"
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR"
fallocate -l 256M "$KYTE_DISK_DATA_DIR/device.img"
kytestore_chunkserver 19000 --rootserver-endpoints="$KYTE_RS_ENDPOINT" --admin-port=19001 --format-spdk &
```

When CS logs `registered node=` and MS logs `MetaServer bound namespace_id=`, check the disk with `chunk_tools status --admin 127.0.0.1:19001`. Use the exported `KYTESTORE_PREFIX` and `KYTE_RS_ENDPOINT` to build the SDK examples, create a single-replica Blob and read it back. [Build and run the examples](sdk-examples.md#build-and-run)

On subsequent starts, use the same three disk and node paths and run `kytestore_chunkserver 19000 --rootserver-endpoints="$KYTE_RS_ENDPOINT" --admin-port=19001`. Reserve `--format-spdk` for first initialization. On multiple hosts, use reachable service addresses, one CS per disk and one shared node configuration directory per host. [RootServer deployment](rootserver.md) · [MetaServer deployment](metaserver.md) · [ChunkServer disk settings](build.md#chunkserver-storage-target)
