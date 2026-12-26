<!-- source: fb844308eaa9 -->
# Usuários, permissões e TLS {#users-permissions-and-tls}

Por padrão, o GuaraMQ inicia em modo de desenvolvimento: há um único usuário embutido (`guest`/`guest`) com acesso irrestrito, e a porta HTTP de administração fica aberta sem autenticação. Em qualquer ambiente compartilhado ou de produção, ative o controle de acesso informando um arquivo de usuários.

## Arquivo de usuários {#users-file}

Defina usuários, hashes de senha com salt, tags administrativas e permissões por recurso em um arquivo JSON:

```json
{"users": [
  {"name": "admin", "password_hash": "<saída de guaramq hash-password>", "tags": ["administrator"],
   "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
  {"name": "billing", "password_hash": "...", "tags": ["monitoring"],
   "permissions": {"configure": "^billing\\.", "write": "^$", "read": "^(orders|billing\\..*)$"}}
]}
```

Gere o hash de cada senha com `guaramq hash-password` e inicie o broker apontando para o arquivo:

```bash
guaramq hash-password 'my secret'             # PBKDF2-SHA256 com salt
guaramq --users-file users.json ...
```

O GuaraMQ monitora o arquivo e o recarrega automaticamente sempre que ele é alterado — não é preciso reiniciar o broker.

## Permissões {#permissions}

O modelo de permissões segue o padrão do RabbitMQ: três expressões regulares avaliadas contra os nomes de exchanges e filas (a exchange padrão se chama `amq.default`).

| Permissão | Permite |
|---|---|
| `configure` | Declarar e remover exchanges e filas |
| `write` | Publicar em uma exchange; criar binding *para* uma fila |
| `read` | Consumir e esvaziar (purge) uma fila; criar binding *a partir de* uma exchange |

Essas regras valem de forma consistente para AMQP 0-9-1, AMQP 1.0 (SASL PLAIN) e todos os modos de cluster.

## Administração e console {#admin-and-console}

Com `--users-file` ativo, a porta de administração exige autenticação HTTP Basic, e o nível de acesso é determinado pelas tags do usuário:

- **`monitoring`**: acesso somente leitura à API de administração, métricas e console web.
- **`administrator`**: acesso operacional completo, incluindo redrive, purge, alterações de configuração em tempo de execução, backup e gestão de membros do cluster.

Toda ação administrativa e toda recusa de acesso é registrada no log sob o target `audit` (incluindo usuário, rota e resultado). O endpoint `/health` permanece sem autenticação para que load balancers e probes do orquestrador possam consultá-lo livremente.

## TLS {#tls}

Forneça um certificado e uma chave privada em formato PEM para ativar criptografia de transporte:

```bash
guaramq --tls-cert server.pem --tls-key server-key.pem ...
```

- Ativa AMQPS em `--amqps-addr` (`0.0.0.0:5671`) e serve a API de administração e o console web via HTTPS.
- Informe `--tls-client-ca ca.pem` para exigir e validar certificados de cliente (mTLS). A autorização continua baseada nas credenciais e permissões do usuário autenticado.
- Informe `--amqp-plain false` para fechar a porta AMQP sem criptografia depois que os clientes migrarem para AMQPS.
- O tiering no S3 aceita endpoints `https://`, validados com `--s3-ca-file` ou com as CAs do sistema operacional.

!!! warning "Atenção"
    O tráfego interno entre nós do cluster (Raft e o barramento interno) e o scaler gRPC do KEDA ainda não são criptografados. Mantenha-os em uma rede privada e isolada.
