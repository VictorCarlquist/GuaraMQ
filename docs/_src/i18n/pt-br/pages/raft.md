<!-- source: 7f8c21e3c0e6 -->
# Raft {#raft}

Um cluster de 3 ou 5 nós, cada um com o próprio armazenamento local, replicado com Raft. Sem banco de dados externo.

## Iniciando um cluster {#starting-a-cluster}

Cada nó recebe a lista completa de peers, no formato `id=raft_addr@amqp_addr@admin_addr@grpc_addr`. Três nós numa máquina:

```bash
PEERS="1=127.0.0.1:7001@127.0.0.1:5672@127.0.0.1:8080@127.0.0.1:9090,\
2=127.0.0.1:7002@127.0.0.1:5673@127.0.0.1:8081@127.0.0.1:9091,\
3=127.0.0.1:7003@127.0.0.1:5674@127.0.0.1:8082@127.0.0.1:9092"

for i in 1 2 3; do
  ./target/release/guaramq --storage-backend raft --raft-node-id $i --raft-peers "$PEERS" \
    --raft-addr 127.0.0.1:700$i --amqp-addr 127.0.0.1:567$((1 + i)) \
    --admin-addr 127.0.0.1:808$((i - 1)) --grpc-addr 127.0.0.1:909$((i - 1)) \
    --data-dir ./data/n$i &
done
```

Conecte-se a qualquer nó: os que não são o líder encaminham o tráfego AMQP e de administração para o líder.

```bash
curl localhost:8081/admin/cluster        # {"mode": "raft", "node_id": "1", "leader_node_id": "1", "leader_epoch": 2}
```

## Como ele se comporta {#how-it-behaves}

- **As escritas precisam de quórum.** 2 de 3, ou 3 de 5. Sem quórum, as publicações esperam em vez de serem confirmadas e perdidas depois.
- **Pre-Vote.** Um nó que ficou isolado não consegue atrapalhar um líder saudável quando volta.
- **Fail-stop ao perder a liderança.** Um líder que perde o seu termo sai (código 75) e volta como seguidor. Deixe o seu supervisor reiniciá-lo.
- **Um fsync por rodada, no log do Raft.** Todos os grupos Raft de um nó gravam num único log compartilhado, e cada fsync torna durável o que todos eles têm pendente. Cada nó aplica as escritas aos próprios logs de exchange e estado das filas sem esperar o disco, e as torna duráveis num checkpoint a cada segundo. Depois de uma queda, ele reaplica o log do Raft a partir do último checkpoint, então nada confirmado se perde.
- **Log e RPCs binários, atualizados no lugar.** O log do Raft e as mensagens entre os nós são binários. Um nó novo ainda lê um log gravado por um mais antigo e fala JSON com os peers que ainda não foram atualizados, então você pode atualizar [um nó por vez](releases.html). Voltar para a versão anterior não é possível: depois que um nó roda uma versão com o log do Raft compartilhado, um binário mais antigo se recusa a iniciar com os dados dele. Faça um [backup](backup.html) antes.
- **A replicação não espera uma ida e volta por lote.** O líder mantém até 32 lotes em voo para cada seguidor e grupo, então uma rede com um milissegundo de latência entre os nós não limita os commits a um lote por ida e volta. Peers numa versão anterior recebem um lote por ida e volta, como antes.
- **Seguidores atrasados alcançam por snapshot.** Os snapshots levam um manifesto (topologia, estado das filas, cabeças dos logs), nunca os eventos. O nó atrasado puxa dos outros só os eventos que faltam, em blocos.
- **A retenção é replicada.** Todas as réplicas apagam o mesmo intervalo.

## Ajustes {#tuning}

| Opção | Padrão |
|---|---|
| `--raft-heartbeat-ms` | 50 |
| `--raft-election-timeout-min-ms` / `-max-ms` | 150 / 300 |
| `--raft-append-window` | 32 lotes em voo por seguidor e grupo (0 = um por ida e volta) |
| `--raft-snapshot-every` | 50000 entradas |
| `--raft-local-mode` | `fs_log` (também `embedded_kv`, `hybrid`) |

Numa rede ocupada ou instável, aumente os timeouts de eleição antes de qualquer outra coisa.

Adicionar e remover nós em tempo de execução, e reparar uma réplica quebrada, está em [Membros e ressincronização](membership.html).
