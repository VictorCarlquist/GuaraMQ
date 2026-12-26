# Users, permissions and TLS

Out of the box, GuaraMQ runs in development mode: a single built-in user (`guest`/`guest`) has full permissions and the admin HTTP port requires no authentication. For any shared or production environment, enable access control by supplying a users file.

## Users file

Define users, salted password hashes, admin tags, and per-resource permissions in a JSON file:

```json
{"users": [
  {"name": "admin", "password_hash": "<output of guaramq hash-password>", "tags": ["administrator"],
   "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
  {"name": "billing", "password_hash": "...", "tags": ["monitoring"],
   "permissions": {"configure": "^billing\\.", "write": "^$", "read": "^(orders|billing\\..*)$"}}
]}
```

Generate each password hash with `guaramq hash-password` and start the broker pointing at the file:

```bash
guaramq hash-password 'my secret'             # PBKDF2-SHA256 with salt
guaramq --users-file users.json ...
```

GuaraMQ watches the file and reloads it automatically whenever it changes — no broker restart is required.

## Permissions

GuaraMQ uses the same permission model as RabbitMQ: three regular expressions matched against exchange and queue names (the default exchange is named `amq.default`).

| Permission | Allows |
|---|---|
| `configure` | Declare and delete exchanges and queues |
| `write` | Publish to an exchange; bind *to* a queue |
| `read` | Consume from and purge a queue; bind *from* an exchange |

These rules are enforced consistently across AMQP 0-9-1, AMQP 1.0 (SASL PLAIN), and every clustering mode.

## Admin and console

When `--users-file` is active, the admin port requires HTTP Basic authentication, and access is governed by user tags:

- **`monitoring`**: read-only access to the Admin API, metrics, and web console.
- **`administrator`**: full operational access, including redrive, purge, runtime configuration changes, backups, and cluster membership operations.

Every administrative action and every access denial is logged under the `audit` target (recording user, route, and outcome). The `/health` endpoint remains unauthenticated so load balancers and orchestrator probes can reach it freely.

## TLS

Provide a PEM certificate and private key to enable transport encryption:

```bash
guaramq --tls-cert server.pem --tls-key server-key.pem ...
```

- Opens AMQPS on `--amqps-addr` (`0.0.0.0:5671`) and serves the Admin API and web console over HTTPS.
- Pass `--tls-client-ca ca.pem` to require and validate client certificates (mutual TLS). Authorization still comes from the authenticated user's credentials and permissions.
- Pass `--amqp-plain false` to close the unencrypted AMQP listener once clients have moved to AMQPS.
- S3 tiering supports `https://` endpoints, validated against `--s3-ca-file` or the host's system CAs.

!!! warning
    Inter-node cluster traffic (Raft and the internal bus) and the KEDA gRPC scaler are not encrypted yet. Keep them on a private, isolated network.
