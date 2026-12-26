<!-- source: 36ce8cecedf0 -->
# Instalação {#installation}

O GuaraMQ é distribuído como um único binário escrito em Rust. Ele não exige JVM, runtime Erlang nem banco de dados externo (a menos que você opte por usá-lo com PostgreSQL).

## Compilar a partir do código-fonte {#build-from-source}

Você só precisa de uma versão recente do toolchain Rust — o caminho mais simples é instalá-lo via [rustup](https://rustup.rs).

```bash
git clone https://github.com/VictorCarlquist/GuaraMQ.git
cd GuaraMQ
cargo build --release
./target/release/guaramq --data-dir ./data
```

Pronto: isso sobe um broker de nó único usando o backend padrão `fs_log`, escutando nas portas padrão.

## Docker {#docker}

Se preferir não compilar localmente, você pode rodar a imagem oficial diretamente:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # aguarde "GuaraMQ v0.4.0 pronto"; Ctrl+C interrompe apenas os logs, não o broker
```

Use `docker stop guaramq` para parar o broker e `docker start guaramq` para iniciá-lo novamente mantendo todos os dados. Se omitir `-d`, o GuaraMQ roda em primeiro plano no terminal atual — basta abrir outro terminal para acompanhar o [tutorial](tutorial.html).

O contêiner grava seus dados em `/data`, portanto monte sempre um volume persistente nesse caminho para preservar os eventos ao recriar o contêiner. Se você montar um diretório do host (bind mount) em vez de um volume nomeado do Docker, ajuste as permissões antes com `chown 65532:65532`, pois a imagem roda como usuário não root. Para ver mais detalhes sobre diretórios do host, um `compose.yaml` de produção e a configuração no Kubernetes, consulte [Diretório de dados e volumes](data.html).

A imagem é *distroless* (não contém shell), executa como usuário não root e é assinada criptograficamente. Em produção, fixe sempre uma versão específica — veja as tags disponíveis e como verificar a assinatura em [Versões e atualizações](releases.html).

Para gerar a imagem localmente a partir do código-fonte, execute: `docker build -t guaramq .`

!!! note "Descritores de arquivo"
    Cada conexão de cliente e cada segmento de log aberto consomem um descritor de arquivo. Ao iniciar, o GuaraMQ eleva automaticamente seu limite *soft* de `RLIMIT_NOFILE` até o limite *hard* do contêiner e registra esse valor no log (`file descriptor limit`). Caso apareça um aviso indicando que o limite está baixo, aumente-o no runtime do contêiner, por exemplo: `docker run --ulimit nofile=1048576:1048576 ...`.

## Portas {#ports}

| Porta | Finalidade |
|---|---|
| 5672 | AMQP 0-9-1 e AMQP 1.0 (o broker detecta o protocolo automaticamente) |
| 5671 | AMQPS quando o TLS está habilitado (veja [Segurança](security.html)) |
| 8080 | API HTTP de administração, [console web](console.html), Prometheus `/metrics` e scaler HTTP do KEDA |
| 9090 | KEDA External Scaler (gRPC); passe um `--grpc-addr` vazio para desativá-lo |

## Todas as opções {#every-option}

Para listar todas as opções disponíveis na linha de comando, execute:

```bash
./target/release/guaramq --help
```

Toda flag de linha de comando também pode ser definida por variável de ambiente: `--data-dir` corresponde a `GUARAMQ_DATA_DIR`, `--storage-backend` corresponde a `GUARAMQ_STORAGE_BACKEND`, e assim por diante. Quando ambas são informadas, a linha de comando tem prioridade sobre a variável de ambiente. Confira a lista completa em [Configuração](configuration.html).

## Verificando se o broker está no ar {#check-that-it-is-alive}

Confirme que o broker responde corretamente e abra o console web:

```bash
curl localhost:8080/health          # retorna "ok"
open http://localhost:8080/ui       # abre o console web
```

!!! tip "Dica"
    Quando iniciado sem `--users-file`, o GuaraMQ roda em modo de desenvolvimento com um único usuário (`guest`/`guest`) com acesso total e a porta de administração aberta. Isso é prático para testes locais, mas não deve ser usado em produção — veja [Usuários, permissões e TLS](security.html).

Próximo: [publique e consuma seus primeiros eventos](tutorial.html).
