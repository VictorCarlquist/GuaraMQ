<!-- source: ae61efdeae40 -->
# Versões e atualizações {#releases-and-upgrades}

Toda versão é uma tag git. Enviar `vX.Y.Z` roda os testes, compila a imagem para amd64 e arm64, faz o scan, assina e publica o GitHub Release. Ninguém compila uma versão no notebook.

## Imagens {#images}

As imagens ficam no GitHub Container Registry:

```bash
docker pull ghcr.io/victorcarlquist/guaramq:0.3.0
```

| Tag | Aponta para | Muda? |
|---|---|---|
| `0.2.1` | exatamente aquela versão | nunca |
| `0.2` | a `0.2.x` mais nova | sim, a cada patch |
| `latest` | a versão estável mais nova | sim |
| `0.3.0-rc.1` | uma release candidate | nunca; não move `0.2` nem `latest` |
| `edge` | o último commit na `main` | a cada merge |
| `sha-3f76433` | um commit na `main` | nunca |

Em produção, fixe a versão completa (`0.2.1`) ou, melhor ainda, o digest (`ghcr.io/victorcarlquist/guaramq@sha256:...`). `latest` e `edge` são para o seu notebook.

> não existe a tag `0` enquanto a versão for 0.x: na 0.x, uma minor pode quebrar coisas.

A imagem é distroless: glibc e o binário `guaramq`, sem shell, sem gerenciador de pacotes, sem OpenSSL (o TLS é rustls). Ela roda como o usuário `nonroot` (uid 65532), guarda os dados em `/data` e tem cerca de 17 MB para baixar.

## O que é verificado antes de uma versão {#what-is-checked-before-a-release}

- Clippy, testes unitários e a suíte e2e inteira (com PostgreSQL e um servidor S3).
- Trivy no `Cargo.lock` e na imagem: um alerta HIGH ou CRITICAL que tenha correção bloqueia a versão.
- O binário é compilado com `cargo auditable`, então os scanners também enxergam os crates compilados nele, não só os pacotes do sistema.
- A tag precisa bater com a versão no `Cargo.toml` e apontar para um commit na `main`.

## Verificando uma imagem {#verifying-an-image}

As imagens são assinadas com o [cosign](https://docs.sigstore.dev/) no modo keyless: a assinatura diz "compilada pelo workflow de imagem deste repositório, a partir desta tag". Não existe chave para vazar.

```bash
cosign verify ghcr.io/victorcarlquist/guaramq:0.3.0 \
  --certificate-identity-regexp '^https://github.com/VictorCarlquist/GuaraMQ/\.github/workflows/image\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Cada imagem também traz um SBOM e um atestado de proveniência do build:

```bash
docker buildx imagetools inspect ghcr.io/victorcarlquist/guaramq:0.3.0 --format '{{ json .SBOM }}'
```

## Versões {#versions}

O GuaraMQ segue o [SemVer](https://semver.org). Para um broker, "compatível" significa mais que a API: significa os **dados em disco** e o **protocolo entre os nós do cluster**.

| Versão | Dados em disco | Protocolo do cluster | Atualização rolling |
|---|---|---|---|
| patch (`0.2.0` → `0.2.1`) | sem mudança | sem mudança | sim |
| minor, enquanto 0.x (`0.2` → `0.3`) | pode mudar; lê a minor anterior | pode mudar | as notas da versão dizem |
| major, a partir da 1.0 | pode precisar de migração | pode mudar | as notas da versão trazem os passos |

Regras que nunca mudam:

- Uma versão nova sempre abre os dados da minor anterior. Você nunca precisa restaurar um backup para atualizar um passo.
- Pular minors (`0.2` → `0.4`) não é suportado: passe pela `0.3`.
- Downgrades não são suportados depois que a versão nova gravou no diretório de dados. Faça um [backup](backup.html) antes de atualizar.

## Atualizando um cluster {#upgrading-a-cluster}

Para um patch, ou uma minor cujas notas dizem que a atualização rolling é suportada:

1. Atualize um seguidor por vez. Espere ele voltar ao grupo (`GET /admin/cluster`) antes do próximo.
2. Atualize o líder por último. A liderança passa para um nó já atualizado.

Se as notas dizem que a atualização não é rolling, pare o cluster inteiro, atualize todos os nós e inicie de novo.

## Correções de segurança {#security-fixes}

As imagens base e os crates são atualizados pelo Dependabot toda semana. Todo merge publica `edge`. Quando uma correção importa (um alerta que afeta o GuaraMQ), ela sai como uma nova versão patch: uma tag publicada nunca é recompilada, então `0.2.1` são os mesmos bytes para sempre.

## Lançando uma versão (mantenedores) {#cutting-a-release-maintainers}

```bash
# 1. bump the version in Cargo.toml and, for a minor or major, write its notes in
#    .github/release-notes/X.Y.Z.md (is the upgrade rolling?); merge it to main
# 2. tag the merge commit and push the tag
git switch main && git pull
git tag -s v0.2.0 -m "GuaraMQ 0.2.0"
git push origin v0.2.0
```

Para uma release candidate, crie a tag `v0.2.0-rc.1` (o Cargo.toml já pode dizer `0.2.0`). O workflow recusa uma tag que não bate com o `Cargo.toml` ou que não está na `main`.
