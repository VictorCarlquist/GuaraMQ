<!-- source: 1110ed3f7c79 -->
# Usuários, permissões e TLS {#users-permissions-and-tls}

De fábrica, o GuaraMQ roda em modo de desenvolvimento: um usuário (`guest`/`guest`) com acesso total e a porta de administração aberta. Para qualquer coisa compartilhada, dê a ele um arquivo de usuários.

## Arquivo de usuários {#users-file}

```json
{"users": [
  {"name": "admin", "password_hash": "<output of guaramq hash-password>", "tags": ["administrator"],
   "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
  {"name": "billing", "password_hash": "...", "tags": ["monitoring"],
   "permissions": {"configure": "^billing\\.", "write": "^$", "read": "^(orders|billing\\..*)$"}}
]}
```

```bash
guaramq hash-password 'my secret'             # PBKDF2-SHA256 with salt
guaramq --users-file users.json ...
```

O arquivo é recarregado sozinho quando muda. Sem restart.

## Permissões {#permissions}

O mesmo modelo do RabbitMQ: três expressões regulares sobre os nomes dos recursos (a exchange padrão é `amq.default`).

| Permissão | Permite |
|---|---|
| `configure` | Declarar e apagar exchanges e filas |
| `write` | Publicar numa exchange; fazer bind *para* uma fila |
| `read` | Consumir e esvaziar (purge) uma fila; fazer bind *a partir de* uma exchange |

Elas valem para AMQP 0-9-1, AMQP 1.0 (SASL PLAIN) e todos os modos de cluster.

## Administração e console {#admin-and-console}

A porta de administração pede login HTTP Basic. Usuários com a tag `monitoring` podem ler; `administrator` pode agir (redrive, purge, configurar, backup, membros). Toda ação administrativa e toda recusa é registrada no log com o target `audit` (usuário, rota, resultado). `/health` continua aberto para as probes.

## TLS {#tls}

```bash
guaramq --tls-cert server.pem --tls-key server-key.pem ...
```

- AMQPS em `--amqps-addr` (`0.0.0.0:5671`), administração e console por HTTPS.
- `--tls-client-ca ca.pem` exige certificados de cliente (TLS mútuo). A autorização continua vindo das credenciais do usuário.
- `--amqp-plain false` fecha a porta AMQP sem TLS.
- O tiering no S3 aceita endpoints `https://`, validados contra `--s3-ca-file` ou as CAs do sistema.

!!! warning "Atenção"
    O tráfego entre os nós do cluster (Raft e o barramento interno) e o scaler gRPC do KEDA ainda não são criptografados. Mantenha-os numa rede interna.
