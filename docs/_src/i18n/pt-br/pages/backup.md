<!-- source: e2caf12f932a -->
# Backup e restauração {#backup-and-restore}

Os backups são lógicos e incrementais, e passam pelas mesmas interfaces de armazenamento que todo o resto. Por isso funcionam com qualquer backend, e você pode restaurar num backend diferente (backup do `fs_log`, restauração no `embedded_kv`).

## Com o broker rodando {#with-the-broker-running}

Inicie o broker com `--backup-dir /backups`, e então:

```bash
curl -u admin:... -X POST localhost:8080/admin/backup \
     -H 'content-type: application/json' -d '{"name": "nightly"}'
curl -u admin:... localhost:8080/admin/backups
```

Rode de novo com o mesmo nome e só o que mudou é exportado.

## Offline {#offline}

Com o broker parado, usando as mesmas opções de armazenamento do broker:

```bash
guaramq backup  --to /backups/nightly --data-dir ./data
guaramq restore --from /backups/nightly --data-dir ./data-new                          # everything
guaramq restore --from /backups/nightly --data-dir ./data-new --until-ms 1764430000000  # point in time
```

## Um cluster novo a partir de um backup {#a-new-cluster-from-a-backup}

```bash
guaramq --storage-backend raft ... --restore-from /backups/nightly
```

O primeiro líder restaura pelo Raft, então todas as réplicas recebem os dados. No Multi-Raft há um diretório por grupo (`group-<g>`), e o cluster novo precisa ter o mesmo número de grupos.

## Como funciona {#how-it-works}

- **Incremental**: os logs são append-only, então cada execução exporta só os offsets depois do backup anterior. Se uma exchange foi recriada, ou se a retenção apagou além do fim do backup, essa exchange é exportada de novo do zero. Um backup pode guardar mais histórico que o log ao vivo.
- **Consistente e seguro contra quedas**: o estado das filas é lido antes das cabeças dos logs, então nenhuma fila aponta além dos eventos exportados. Arquivos novos levam um número de geração, cada bloco tem um CRC, e o `manifest.json` é substituído de forma atômica no fim. Um backup interrompido deixa o anterior intacto.
- **Ponto no tempo**: cada log volta ao seu último evento com `timestamp <= until`. As posições das filas, as novas tentativas, os ponteiros da DLQ e os bindings são ajustados para que nada aponte para um offset que não existe mais.
- **As versões são preservadas**: as versões dos agregados anteriores ao primeiro offset do backup são salvas, então um log restaurado nunca reutiliza uma versão.
- **Destino seguro**: a restauração só roda num destino vazio. Foi interrompida? Rode de novo e ela continua de onde parou.

!!! note "Nota"
    Os snapshots de agregado (`PUT .../snapshot`) são um cache reconstruído a partir dos eventos, então não entram no backup.
