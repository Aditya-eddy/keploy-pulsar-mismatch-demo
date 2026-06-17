# keploy-pulsar-mismatch-demo

A minimal **Apache Pulsar producer** used to exercise Keploy's **payload-aware
Pulsar mock matching** during record/replay — and to reproduce the
`200 → 500` divergence that happens when a producer's message payload carries a
**non-deterministic field** that isn't configured as body-noise.

## How it works

The app exposes a tiny HTTP API:

| Route        | Behaviour |
|--------------|-----------|
| `GET /order` | Synchronously produces ONE JSON message to Pulsar, returns `200 {"message":"order dispatched"}` (or `500` if the produce fails). |
| `GET /healthz` | `200` — readiness probe. |

The message body is deterministic **except** for a `crypto/rand` `nonce` (and an
`eventTs`):

```json
{ "orderId": "order-1", "status": "DISPATCHED", "eventTs": 1718000000000, "nonce": "9f2a…" }
```

- During **`keploy record`**, the real broker acks the SEND → `/order` returns `200`.
- During **replay**, the handler runs again and generates a **fresh** `nonce`, so
  the live SEND payload differs from the recorded mock on a field that is *not*
  body-noise. Keploy's payload-aware Pulsar matcher rejects the SEND, the
  producer's `Send` times out, and `/order` returns `500`.

That `200 → 500` flip (and the `payload-aware mock mismatch for SEND` the agent
logs) is the behaviour this repo is here to demonstrate. Add `nonce`/`eventTs`
to body-noise (`test.globalNoise`) and the replay passes.

## Layout

```
app/    Go producer (main.go, Dockerfile)
k8s/    namespace + Pulsar standalone broker + the app
```

## Configuration (env)

| Var           | Default                                            |
|---------------|----------------------------------------------------|
| `PULSAR_URL`   | `pulsar://pulsar:6650`                             |
| `PULSAR_TOPIC` | `persistent://public/default/repro-events`        |
| `HTTP_ADDR`    | `:8080`                                            |

## Run on Kubernetes

```bash
# 1. Build the app image
docker build -t reproapp:latest ./app

# 2. Make it available to the cluster
#    kind:      kind load docker-image reproapp:latest
#    minikube:  minikube image load reproapp:latest
#    remote:    push to a registry and edit k8s/reproapp.yaml's `image`

# 3. Deploy the broker + app
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/pulsar.yaml
kubectl -n pulsar-keploy-demo rollout status deploy/pulsar    # ~30–60s to boot
kubectl apply -f k8s/reproapp.yaml
kubectl -n pulsar-keploy-demo rollout status deploy/reproapp

# 4. Hit it (expect 200 "order dispatched")
kubectl -n pulsar-keploy-demo run curl --rm -i --restart=Never \
  --image=curlimages/curl:8.10.1 -- -s http://reproapp:8080/order
```

Enroll `reproapp` in Keploy record, drive `/order`, then replay: the recorded
`/order` returns `200`, the replay returns `500` with a Pulsar SEND
payload-aware mismatch.

## Run locally (without Kubernetes)

```bash
# Pulsar broker
docker run -d --name pulsar -p 6650:6650 -p 8080:8080 \
  apachepulsar/pulsar:3.3.0 bin/pulsar standalone

# App
cd app && go run . &      # listens on :8080, talks to pulsar://pulsar:6650
PULSAR_URL=pulsar://127.0.0.1:6650 go run .   # or override for host networking

curl -s localhost:8080/order   # -> {"message":"order dispatched"}
```
