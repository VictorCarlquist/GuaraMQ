<!-- source: b872f65fc4a6 -->
# Raft {#raft}

No modo Raft, você roda um cluster autossuficiente de 3 ou 5 nós, em que cada nó mantém o próprio armazenamento local e replica o estado pelo protocolo de consenso Raft — sem precisar de banco de dados externo. Usar um número ímpar de nós permite tolerar a queda de 1 nó (em clusters de 3 nós) ou de 2 nós (em clusters de 5 nós) mantendo o quórum por maioria.

## Iniciando um cluster {#starting-a-cluster}

Todo nó precisa receber a lista completa de peers no formato `id=raft_addr@amqp_addr@admin_addr@grpc_addr` (ID do nó seguido pelos endereços de Raft, AMQP, HTTP de administração e gRPC). Veja como subir um cluster local de três nós na mesma máquina:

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

Os clientes podem se conectar a qualquer nó: os seguidores encaminham automaticamente o tráfego AMQP e de administração para o líder atual.

```bash
curl localhost:8081/admin/cluster        # {"mode": "raft", "node_id": "1", "leader_node_id": "1", "leader_epoch": 2}
```

## Como o Raft funciona no GuaraMQ {#how-it-behaves}

- **Escritas exigem quórum.** Um commit precisa da maioria dos nós: 2 de 3, ou 3 de 5. Sem quórum, as publicações aguardam em vez de serem confirmadas localmente com risco de perda posterior.
- **Pre-Vote evita tempestades de eleição.** Um nó que ficou isolado verifica antes se os peers estão saudáveis ao retornar à rede, evitando interromper um líder saudável com eleições desnecessárias.
- **Fail-stop ao perder a liderança.** Um líder que perde seu termo encerra o processo imediatamente (código de saída `75`) e volta como seguidor ao ser reiniciado. Mantenha o GuaraMQ sob um supervisor de processos configurado para reiniciá-lo automaticamente.
- **Um `fsync` por rodada em um log compartilhado do Raft.** Todos os grupos Raft de um nó gravam em um único log compartilhado, de modo que cada `fsync` torna duráveis todas as entradas pendentes de uma só vez. Cada nó aplica as escritas confirmadas aos próprios logs de exchange e ao estado das filas sem bloquear em disco, persistindo tudo em um checkpoint a cada segundo. Após uma queda, o nó reaplica o log do Raft a partir do último checkpoint, garantindo que nenhuma mensagem confirmada se perca.
- **Log e RPCs binários com atualização gradual.** O log do Raft e os RPCs entre nós usam formato binário. Nós atualizados continuam lendo logs gravados por versões anteriores e conversam em JSON com peers que ainda não foram atualizados, permitindo fazer rolling upgrade [um nó por vez](releases.html). Não é possível fazer downgrade: assim que um nó passa a rodar uma versão com o log compartilhado do Raft, um binário mais antigo recusa-se a iniciar com esses dados. Faça um [backup](backup.html) antes de atualizar.
- **Replicação em pipeline.** O líder mantém até 32 lotes em trânsito (*in-flight*) para cada seguidor e grupo, evitando que a latência da rede (como 1 ms de round-trip entre nós) limite os commits a um lote por round-trip. Peers em versões anteriores continuam recebendo um lote por round-trip.
- **Recuperação leve por snapshot.** Seguidores atrasados se atualizam por meio de snapshots que carregam apenas um manifesto (topologia, estado das filas e posições dos logs), nunca os eventos em si. O nó atrasado então busca apenas os eventos que faltam, em blocos, junto aos outros nós.
- **Retenção replicada.** As políticas de retenção são replicadas via Raft, garantindo que todas as réplicas removam exatamente o mesmo intervalo.

## Ajustes {#tuning}

| Opção | Padrão |
|---|---|
| `--raft-heartbeat-ms` | 50 |
| `--raft-election-timeout-min-ms` / `-max-ms` | 150 / 300 |
| `--raft-append-window` | 32 lotes em trânsito por seguidor e grupo (0 = um por round-trip) |
| `--raft-snapshot-every` | 50000 entradas |
| `--raft-local-mode` | `fs_log` (também `embedded_kv`, `hybrid`) |

Em redes congestionadas ou com latência instável, aumente os timeouts de eleição antes de mexer em qualquer outro parâmetro.

Para adicionar ou remover nós em tempo de execução e reparar uma réplica corrompida, veja [Membros do cluster e ressincronização](membership.html).
