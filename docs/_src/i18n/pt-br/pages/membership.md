<!-- source: 233a48f8e7bb -->
# Membros do cluster e ressincronização {#membership-and-resync}

Em produção, nós entram, saem e são substituídos ao longo do tempo. Nos modos Raft e Multi-Raft, você pode adicionar e remover nós em tempo de execução sem derrubar o cluster, e uma réplica que perder dados locais consegue se reparar de forma segura.

## Adicionando um nó {#adding-a-node}

Inicie o novo nó com `--raft-peers` listando a si mesmo e os nós já existentes e, em seguida, registre-o no cluster:

```bash
curl -X POST localhost:8080/admin/cluster/members -H 'content-type: application/json' \
     -d '{"node_id": 4, "raft": "10.0.0.4:7000", "amqp": "10.0.0.4:5672", "admin": "10.0.0.4:8080", "grpc": "10.0.0.4:9090"}'
curl localhost:8080/admin/cluster/members        # líder, votantes, learners e operações em andamento
```

O novo nó entra primeiro como *learner* — ou seja, recebe os dados replicados sem ainda contar para o quórum, evitando que um nó vazio comprometa ou atrase as confirmações. Assim que ele se atualiza por meio de um snapshot, o cluster o promove a *votante*. O `POST` responde `202` imediatamente; acompanhe o progresso via `GET`.

## Removendo um nó {#removing-a-node}

```bash
curl -X DELETE localhost:8080/admin/cluster/members/2
```

A remoção é recusada (`409`) se os votantes restantes deixarem de formar uma maioria ativa. Essa proteção impede que você reduza o cluster a ponto de perder o quórum e travar as escritas.

## Ressincronização automática {#automatic-resync}

Cada nó verifica a própria réplica a cada `--raft-resync-check-ms` (10 s). Se algum segmento estiver faltando, ele executa um fluxo seguro de autorrecuperação:

1. O nó solicita ao líder a sua remoção do conjunto de membros.
2. Grava um marcador `RESYNC` e encerra o processo (código de saída `75`, para que o supervisor o reinicie).
3. Ao reiniciar, apaga a sua cópia local dos dados e pede para reentrar como *learner*.
4. Recebe um snapshot dos demais nós e é promovido novamente a votante.

Por que não simplesmente apagar o disco e reiniciar o nó direto? Porque um votante que perde seus dados também perde o registro do seu voto e das entradas que já confirmou. Se ele voltasse imediatamente votando no quórum, poderia violar as garantias do Raft e causar perda de dados já confirmados. Sair primeiro do conjunto de votantes garante que a recuperação seja segura.

Você também pode disparar a ressincronização manualmente:

```bash
curl -X POST localhost:8080/admin/cluster/members/3/resync
```

Outra opção é criar um arquivo `RESYNC` vazio no diretório de dados do nó antes de reiniciá-lo.

## Multi-Raft {#multi-raft}

No Multi-Raft, as mesmas operações estão disponíveis por grupo, a partir de qualquer nó:

```bash
curl localhost:8080/admin/groups/0/members
curl -X POST localhost:8080/admin/groups/0/members -d '{"node_id": 3, "raft": "...", ...}'
curl -X DELETE localhost:8080/admin/groups/0/members/3
curl -X POST localhost:8080/admin/groups/0/members/3/resync
```

É assim que você aumenta ou reduz o número de réplicas de um grupo criado com `--raft-replicas`.

!!! note "Nota"
    No Multi-Raft, uma ressincronização reinicia o nó inteiro; os outros grupos dele apenas se atualizam a partir dos próprios logs.
