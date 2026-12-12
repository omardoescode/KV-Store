# KV-Store (Docker)

## Compile and run

```sh
docker compose up -d --build --wait

# In case persistence is required, run instead:
# DISABLE_PERSISTENCE=0 docker compose up -d --build --wait
```

This builds the images with logging, consistency, fault tolerance and persistence disabled, starts
3 storage nodes and the proxy, and returns when the proxy is ready (all 3 nodes answer). Clients use
the proxy at port 7890. The flags are at the top of `compose.yaml`.

Needs Docker with the compose plugin (`docker compose`).

## Try it

```sh
curl -X POST -d '{"value":"hello"}' http://127.0.0.1:7890/greeting
curl http://127.0.0.1:7890/greeting          # {"value":"hello"}
```

## Stop

```sh
docker compose down -v
```

`-v` also removes the stored data. Leave it out to keep the data for the next start.
