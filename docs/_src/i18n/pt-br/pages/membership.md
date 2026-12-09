<!-- source: f95b2b91f711 -->
# Membros e ressincronização {#membership-and-resync}

Nós vêm e vão. Nos modos Raft, você pode adicioná-los e removê-los em tempo de execução, e uma réplica que perde dados se repara sozinha.

## Adicionando um nó {#adding-a-node}

Inicie o nó novo com `--raft-peers` listando ele mesmo e os outros, e então avise o cluster:

```bash
curl -X POST localhost:8080/admin/cluster/members -H 'content-type: application/json' \
     -d '{"node_id": 4, "raft": "10.0.0.4:7000", "amqp": "10.0.0.4:5672", "admin": "10.0.0.4:8080", "grpc": "10.0.0.4:9090"}'
curl localhost:8080/admin/cluster/members        # leader, voters, learners, operations in progress
```

O nó entra como *learner* (ainda não conta para o quórum), alcança os outros por um snapshot e é promovido a votante. A chamada responde `202` na hora; acompanhe o progresso com `GET`.

## Removendo um nó {#removing-a-node}

```bash
curl -X DELETE localhost:8080/admin/cluster/members/2
```

Recusado (`409`) se os votantes restantes não tiverem uma maioria viva. Você não consegue remover nós até chegar a um cluster que para de escrever.

## Ressincronização automática {#automatic-resync}

Cada nó verifica a própria réplica a cada `--raft-resync-check-ms` (10 s). Se um segmento está faltando:

1. o nó pede ao líder para removê-lo;
2. ele grava um marcador `RESYNC` e para (sai com 75, o supervisor o reinicia);
3. no restart, ele apaga a sua cópia dos dados e pede para entrar de novo como learner;
4. ele recebe um snapshot dos outros e é promovido.

Por que não simplesmente apagar e reiniciar? Um votante que esquece os seus dados também esquece o seu voto e as entradas que confirmou; se ele continuasse votando, dados já confirmados poderiam se perder. Sair primeiro torna isso seguro.

Você também pode disparar a ressincronização manualmente:

```bash
curl -X POST localhost:8080/admin/cluster/members/3/resync
```

Ou criar um arquivo `RESYNC` vazio no diretório de dados do nó antes de reiniciá-lo.

## Multi-Raft {#multi-raft}

O mesmo, por grupo, em qualquer nó:

```bash
curl localhost:8080/admin/groups/0/members
curl -X POST localhost:8080/admin/groups/0/members -d '{"node_id": 3, "raft": "...", ...}'
curl -X DELETE localhost:8080/admin/groups/0/members/3
curl -X POST localhost:8080/admin/groups/0/members/3/resync
```

É assim que você aumenta ou diminui um grupo criado com `--raft-replicas`.

!!! note "Nota"
    No Multi-Raft, uma ressincronização reinicia o nó inteiro; os outros grupos dele só alcançam os demais a partir dos seus logs.
