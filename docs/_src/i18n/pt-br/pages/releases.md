<!-- source: 7f7d04f58b5f -->
# Releases e atualizações {#releases-and-upgrades}

Toda release do GuaraMQ é automatizada a partir de uma tag git. Enviar `vX.Y.Z` dispara o pipeline de CI para executar a suíte de testes, compilar imagens multiarquitetura (`amd64` e `arm64`), fazer a varredura de vulnerabilidades, assinar os artefatos e publicar o GitHub Release. Nenhuma release é gerada manualmente em um notebook.

## Imagens {#images}

As imagens de contêiner são publicadas no GitHub Container Registry:

```bash
docker pull ghcr.io/victorcarlquist/guaramq:0.4.0
```

| Tag | Aponta para | Muda? |
|---|---|---|
| `0.4.0` | Exatamente aquela release | Nunca |
| `0.4` | A versão `0.4.x` mais recente | Sim, a cada patch |
| `latest` | A release estável mais recente | Sim |
| `0.4.0-rc.1` | Uma release candidate | Nunca; não move `0.4` nem `latest` |
| `edge` | O último commit na `main` | Sim, a cada merge |
| `sha-3f76433` | Um commit específico na `main` | Nunca |

Em produção, fixe sempre a versão completa (`0.4.0`) ou, melhor ainda, o digest imutável (`ghcr.io/victorcarlquist/guaramq@sha256:...`). Deixe `latest` e `edge` apenas para desenvolvimento local.

!!! note "Nota"
    Não existe uma tag flutuante `0` enquanto o GuaraMQ estiver na série `0.x`, pois versões *minor* durante a fase `0.x` podem introduzir mudanças incompatíveis.

A imagem é *distroless*: contém apenas `glibc` e o binário `guaramq` — sem shell, sem gerenciador de pacotes e sem OpenSSL (o TLS é tratado pelo `rustls`). Ela executa como o usuário `nonroot` (UID `65532`), armazena os dados em `/data` e tem cerca de 17 MB para download.

## O que é verificado antes de cada release {#what-is-checked-before-a-release}

Antes de publicar uma nova versão, o pipeline valida:

- **Qualidade de código e testes**: Clippy, testes unitários e toda a suíte ponta a ponta (*e2e*), executada com PostgreSQL e um servidor S3.
- **Varredura de vulnerabilidades**: Trivy no `Cargo.lock` e na imagem final; qualquer alerta `HIGH` ou `CRITICAL` que já possua correção bloqueia a release.
- **Binário auditável**: o executável é compilado com `cargo auditable`, permitindo que scanners inspecionem também os crates Rust compilados no binário, e não apenas os pacotes do sistema operacional.
- **Consistência da tag**: a tag git precisa corresponder à versão em `Cargo.toml` e apontar para um commit na branch `main`.

## Verificando a autenticidade de uma imagem {#verifying-an-image}

As imagens são assinadas com o [cosign](https://docs.sigstore.dev/) no modo *keyless*. Em vez de depender de uma chave estática que poderia vazar, a assinatura comprova criptograficamente que a imagem foi compilada pelo workflow oficial deste repositório a partir da tag correspondente:

```bash
cosign verify ghcr.io/victorcarlquist/guaramq:0.4.0 \
  --certificate-identity-regexp '^https://github.com/VictorCarlquist/GuaraMQ/\.github/workflows/image\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Cada imagem também inclui um SBOM e um atestado de proveniência de build:

```bash
docker buildx imagetools inspect ghcr.io/victorcarlquist/guaramq:0.4.0 --format '{{ json .SBOM }}'
```

## Versionamento e compatibilidade {#versions}

O GuaraMQ segue o [SemVer](https://semver.org). Para um message broker, compatibilidade vai além das APIs de cliente — ela também envolve o **formato dos dados em disco** e o **protocolo entre os nós do cluster**:

| Tipo de release | Dados em disco | Protocolo do cluster | Atualização *rolling* |
|---|---|---|---|
| Patch (`0.4.0` → `0.4.1`) | Sem alterações | Sem alterações | Sim |
| Minor, enquanto `0.x` (`0.2` → `0.3`) | Pode mudar; lê a minor anterior | Pode mudar | Verifique as notas da release |
| Major, a partir de `1.0` | Pode exigir migração | Pode mudar | Siga os passos nas notas da release |

Regras de compatibilidade que nunca mudam:

- Uma versão nova sempre abre os dados gravados pela versão *minor* imediatamente anterior. Você nunca precisa restaurar um backup para avançar um passo.
- Pular versões *minor* (`0.2` → `0.4`) não é suportado: atualize em sequência passando pela `0.3`.
- Downgrades não são suportados depois que a nova versão gravar no diretório de dados. Faça um [backup](backup.html) antes de atualizar.

## Atualizando um cluster {#upgrading-a-cluster}

Para uma release patch, ou para uma minor cujas notas confirmem suporte a atualização *rolling*:

1. Atualize um seguidor por vez, aguardando cada nó retornar ao seu grupo (`GET /admin/cluster`) antes de passar para o próximo.
2. Atualize o líder por último, permitindo que a liderança migre de forma limpa para um nó já atualizado.

Se as notas da release indicarem que a atualização não suporta modo *rolling*, pare o cluster inteiro, atualize todos os nós e inicie o cluster novamente.

## Correções de segurança {#security-fixes}

As imagens base e os crates Rust são atualizados semanalmente pelo Dependabot, e cada merge na `main` publica uma nova imagem `edge`. Quando um alerta de segurança afeta o GuaraMQ, a correção sai em uma nova versão patch. Tags já publicadas nunca são recompiladas ou sobrescritas — `0.4.0` sempre corresponde exatamente aos mesmos bytes.

## Publicando uma release (mantenedores) {#cutting-a-release-maintainers}

```bash
# 1. Atualize a versão no Cargo.toml e, numa minor ou major, escreva as notas em
#    .github/release-notes/X.Y.Z.md (a atualização é nó a nó?); faça o merge na main
# 2. Crie a tag no commit de merge e envie a tag
git switch main && git pull
git tag -s v0.2.0 -m "GuaraMQ 0.2.0"
git push origin v0.2.0
```

Para uma release candidate, crie a tag `v0.2.0-rc.1` (o `Cargo.toml` já pode estar com `0.2.0`). O workflow recusa qualquer tag que não corresponda ao `Cargo.toml` ou que não esteja na `main`.
