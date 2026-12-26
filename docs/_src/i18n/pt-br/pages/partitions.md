<!-- source: abc7ee5c952b -->
# Partições {#partitions}

Por padrão, cada exchange é respaldada por um único log com um único escritor. Esse modelo mantém as versões dos agregados contíguas e a ordenação simples — e, com group commit, já entrega um ótimo desempenho —, mas em algum momento um único log acaba virando gargalo. As partições resolvem isso dividindo a exchange em múltiplos logs paralelos.

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={"x-partitions": 8})
```

Com essa declaração, `orders` passa a ser uma exchange lógica sustentada por 8 logs físicos (`orders~p0` até `orders~p7`), cada um com seu próprio escritor independente. A sua aplicação continua enxergando apenas `orders`: você publica nela, vincula filas a ela e consome dessas filas sem mudar nada no restante do código.

## Como os eventos são divididos {#how-events-are-split}

O GuaraMQ direciona cada evento para uma partição usando um hash estável do `x-aggregate-id`. Como todos os eventos de um mesmo agregado caem sempre na mesma partição, a ordem e o controle de versão por agregado continuam funcionando exatamente como em uma exchange sem partições.

Eventos sem `x-aggregate-id` são distribuídos pelo hash do message id — ou em round-robin caso também não tenham um.

## O que muda {#what-changes}

- **Offsets por partição:** o `x-global-offset` indica a posição do evento dentro do log daquela partição específica, e não na exchange inteira.
- **Consumo paralelo em streams:** os [grupos de consumidores de stream](streams.html) distribuem as partições entre os seus membros, da mesma forma que no Kafka.
- **Observabilidade:** o [console web](console.html) exibe métricas e o estado do log de cada partição separadamente.

## Regras {#rules}

- `x-partitions` é definido no momento da declaração (de 1 a 256) e não pode ser alterado depois.
- Os nomes físicos das partições (como `orders~p3`) são internos: qualquer tentativa de apagá-las, configurá-las ou fazer binding diretamente nelas é recusada. Use sempre o nome lógico da exchange.
- As configurações de retenção, compressão e armazenamento valem igualmente para todas as partições.

!!! tip "Dica"
    As partições escalam a vazão de escrita dentro de um único nó ou de um único grupo Raft. Para distribuir a carga entre vários nós, veja [Multi-Raft](multi-raft.html).

Próximo: [retenção](retention.html).
