# One Compose file, two worktrees

[`compose.yaml`](./compose.yaml) defines a Redis service (`cache`) with a fixed
port (`6399`), a fixed `container_name` (`example-cache`), and a fixed volume
name (`example-cache-data`). Two copies cannot run at the same time with
`docker compose`. [`fed.yaml`](./fed.yaml) imports it, adds a host `probe`
process that reads `{{CACHE_PORT}}`, and defines an `isolated: true` script
(`flush`) — without editing `compose.yaml`.

Copy this directory into a standalone Git repository and start the first copy:

```sh
cp -r examples/compose-worktrees /tmp/compose-worktrees
cd /tmp/compose-worktrees
git init && git add . && git commit -m init

fed start
fed ports list          # 6399  CACHE_PORT
```

Create a second worktree, enable isolation, and start it alongside the first:

```sh
git worktree add -b second ../second
cd ../second
fed isolate enable
fed start
fed ports list          # a free port allocated to this worktree
docker ps               # example-cache and fed-iso-<id>-cache
```

The second worktree gets its own port, container, and volume. The first keeps
the names and port from `compose.yaml`.

To test an isolated script, run `fed flush` from either worktree. It starts a
throwaway Redis container, runs `FLUSHALL` against it, and tears it down —
neither worktree's running cache is affected.

Clean up the second worktree before removing it, then stop the first:

```sh
fed stop && fed clean
cd /tmp/compose-worktrees
git worktree remove ../second
fed stop
```

In the first (non-isolated) checkout, fed leaves Compose's own named volume
alone, just as `docker compose down` would. Remove it manually if you want a
clean slate:

```sh
docker volume rm example-cache-data
```

[`tests/compose_import_test.rs`](../../tests/compose_import_test.rs) exercises
this same workflow against a real Docker daemon.
