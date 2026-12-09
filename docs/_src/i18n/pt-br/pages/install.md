<!-- source: 296b6853839b -->
# Instalação {#installation}

O GuaraMQ é um único binário escrito em Rust. Sem JVM, sem Erlang, sem banco de dados externo (a menos que você queira um).

## Compilar a partir do código-fonte {#build-from-source}

Você precisa de um toolchain recente de Rust (o [rustup](https://rustup.rs) é o jeito mais fácil).

```bash
git clone https://github.com/VictorCarlquist/GuaraMQ.git
cd GuaraMQ
cargo build --release
./target/release/guaramq --data-dir ./data
```

É isso: um nó único usando o armazenamento `fs_log`, ouvindo nas portas padrão.

## Docker {#docker}

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # wait for "GuaraMQ v0.2.0 pronto"; Ctrl+C stops following, not the broker
```

`docker stop guaramq` para o broker e `docker start guaramq` o traz de volta com os mesmos dados. Sem `-d`, o broker roda em primeiro plano naquele terminal, o que também serve: é só abrir outro para o [tutorial](tutorial.html).

A imagem guarda os dados em `/data`, então monte um volume ali se quiser que eles sobrevivam ao contêiner. Um diretório do host precisa de `chown 65532:65532` antes (a imagem não roda como root); os detalhes, um `compose.yaml` de produção e a configuração no Kubernetes estão em [Diretório de dados e volumes](data.html). Ela é distroless (sem shell), roda como usuário não root e é assinada; fixe uma versão em produção. Tags e verificação: [Versões e atualizações](releases.html).

Para compilar a imagem você mesmo: `docker build -t guaramq .`

!!! note "Descritores de arquivo"
    Cada conexão e cada segmento aberto usam um descritor de arquivo. O broker eleva o seu `RLIMIT_NOFILE` soft até o limite hard do contêiner e registra isso no log ao iniciar (`file descriptor limit`). Se ele avisar que o limite está baixo, aumente-o no runtime: `docker run --ulimit nofile=1048576:1048576 ...`.

## Portas {#ports}

| Porta | O quê |
|---|---|
| 5672 | AMQP 0-9-1 e AMQP 1.0 (o broker detecta o protocolo) |
| 5671 | AMQPS, quando o TLS está ligado (veja [Segurança](security.html)) |
| 8080 | API de administração, [console web](console.html), Prometheus `/metrics`, scaler HTTP do KEDA |
| 9090 | KEDA External Scaler (gRPC); passe um `--grpc-addr` vazio para desligá-lo |

## Todas as opções {#every-option}

```bash
./target/release/guaramq --help
```

Toda opção também funciona como variável de ambiente: `--data-dir` vira `GUARAMQ_DATA_DIR`, `--storage-backend` vira `GUARAMQ_STORAGE_BACKEND`, e assim por diante. A linha de comando vence o ambiente. A lista completa está em [Configuração](configuration.html).

## Confira se está de pé {#check-that-it-is-alive}

```bash
curl localhost:8080/health          # ok
open http://localhost:8080/ui       # the web console
```

!!! tip "Dica"
    Sem `--users-file`, o broker roda em modo de desenvolvimento: um usuário (`guest`/`guest`) com acesso total e a porta de administração aberta. Tudo bem no seu notebook, não em produção. Veja [Usuários, permissões e TLS](security.html).

Próximo: [publique e consuma os seus primeiros eventos](tutorial.html).
