<!-- source: cef7ed7afd7d -->
# Partições {#partitions}

Uma exchange tem um escritor, o seu log. É isso que torna as versões contíguas e a ordem simples, e é rápido (group commit), mas em algum momento um único log vira o gargalo. As partições o dividem.

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={"x-partitions": 8})
```

Agora `orders` é uma exchange lógica sustentada por 8 logs físicos (`orders~p0` ... `orders~p7`), cada um com o seu escritor. Os clientes só veem `orders`: você publica nela, faz bind nela, consome de filas ligadas a ela. Nada muda no seu código.

## Como os eventos são divididos {#how-events-are-split}

Por um hash estável do `x-aggregate-id`. Um agregado sempre cai na mesma partição, então a ordem e o controle de versão dele continuam exatamente iguais. Eventos sem agregado são espalhados pelo message id, ou em round robin quando não têm um.

## O que muda {#what-changes}

- Os offsets são por partição: `x-global-offset` é a posição dentro do log daquela partição.
- Os [grupos de consumidores de stream](streams.html) dividem as partições entre os seus membros, como no Kafka.
- O [console web](console.html) mostra cada partição separadamente.

## Regras {#rules}

- `x-partitions` é definido na declaração (de 1 a 256) e não muda depois.
- Os nomes das partições (`orders~p3`) são internos: apagá-las, configurá-las ou fazer bind nelas diretamente é recusado. Use sempre o nome lógico.
- As opções de retenção, compressão e armazenamento valem para todas as partições.

!!! tip "Dica"
    As partições escalam as escritas dentro de um nó ou de um grupo Raft. Para espalhar o trabalho entre nós, veja [Multi-Raft](multi-raft.html).

Próximo: [retenção](retention.html).
