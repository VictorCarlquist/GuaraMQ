<!-- source: 6d7697d50c65 -->
# Backup e restauração {#backup-and-restore}

Os backups do GuaraMQ são **lógicos** e **incrementais**. Como tanto o backup quanto a restauração passam pelas mesmas interfaces de armazenamento usadas pelo restante do broker — em vez de copiar arquivos internos diretamente —, o mecanismo funciona com qualquer backend e permite até migrar entre backends diferentes (por exemplo, fazer backup de `fs_log` e restaurar em `embedded_kv`).

## Com o broker em execução {#with-the-broker-running}

Você pode gerar backups consistentes online sem interromper o tráfego. Inicie o broker com `--backup-dir /backups` e, em seguida, acione e liste os backups pela API administrativa:

```bash
curl -u admin:... -X POST localhost:8080/admin/backup \
     -H 'content-type: application/json' -d '{"name": "nightly"}'
curl -u admin:... localhost:8080/admin/backups
```

Ao executar a requisição novamente com o mesmo `name`, o broker realiza uma exportação incremental, gravando apenas o que mudou desde o backup anterior.

## Backup e restauração offline {#offline}

Com o broker parado, utilize a CLI `guaramq` com as mesmas opções de armazenamento configuradas no broker:

```bash
guaramq backup  --to /backups/nightly --data-dir ./data
guaramq restore --from /backups/nightly --data-dir ./data-new                          # restauração completa
guaramq restore --from /backups/nightly --data-dir ./data-new --until-ms 1764430000000  # ponto no tempo
```

## Criando um novo cluster a partir de um backup {#a-new-cluster-from-a-backup}

Para inicializar um novo cluster Raft ou Multi-Raft diretamente a partir de um backup, passe `--restore-from` ao subir os nós:

```bash
guaramq --storage-backend raft ... --restore-from /backups/nightly
```

O primeiro líder eleito executa a restauração por meio do Raft, garantindo que todas as réplicas recebam os mesmos dados. No modo Multi-Raft, o backup contém um diretório por grupo (`group-<g>`), e o novo cluster precisa ser configurado com o mesmo número de grupos.

## Como funciona {#how-it-works}

- **Incremental**: como os logs de eventos são *append-only*, cada execução exporta apenas os offsets gravados após o backup anterior. Se uma exchange for recriada, ou se a política de retenção remover eventos além do ponto final do último backup, essa exchange é exportada novamente do zero. Assim, um backup pode manter um histórico mais longo do que o log ao vivo.
- **Consistente e seguro contra falhas**: o estado das filas é lido antes das cabeças dos logs, garantindo que nenhuma fila restaurada aponte além dos eventos exportados. Novos arquivos recebem um número de geração, cada bloco possui um checksum CRC e o arquivo `manifest.json` é substituído atomicamente ao final. Se o backup for interrompido no meio, o backup anterior permanece intacto.
- **Recuperação em um ponto no tempo**: ao restaurar com `--until-ms`, cada log retrocede até o último evento com `timestamp <= until`. Posições de filas, novas tentativas agendadas, ponteiros da DLQ e bindings são ajustados automaticamente para que nada referencie um offset que não existe mais.
- **Preservação de versões**: as versões dos agregados anteriores ao primeiro offset do backup são registradas, garantindo que um log restaurado nunca reutilize uma versão já emitida.
- **Destino seguro e retomável**: a restauração só grava em um diretório de destino vazio para evitar sobrescritas acidentais. Se o processo for interrompido, basta executá-lo novamente para continuar de onde parou.

!!! note "Nota"
    Os snapshots de agregado (`PUT .../snapshot`) funcionam como um cache reconstruído a partir dos eventos e, por isso, não entram no backup.
